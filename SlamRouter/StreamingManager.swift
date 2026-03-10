//
//  StreamingManager.swift
//  SlamRouter
//
//  Core logic for capturing camera frames + IMU data, timestamping them on a
//  monotonic clock, and streaming over TCP (USB via iproxy on host).
//  Supports ping/pong (type 0) for host clock offset estimation.
//

import AVFoundation
import CoreMotion
import Foundation
import Network
import VideoToolbox
import Combine

final class StreamingManager: NSObject, ObservableObject {
    @Published var isRunning = false
    @Published var statusText = "Idle"
    @Published var clientConnected = false

    private let sessionQueue = DispatchQueue(label: "slamrouter.capture")
    private let networkQueue = DispatchQueue(label: "slamrouter.network")
    private let motionQueue = OperationQueue()

    private let captureSession = AVCaptureSession()
    private let videoOutput = AVCaptureVideoDataOutput()
    private let motionManager = CMMotionManager()

    private var compressionSession: VTCompressionSession?
    private var listener: NWListener?
    private var connection: NWConnection?
    private var port: UInt16 = 5000
    private var inboundBuffer = Data()
    private var parameterSetsSent = false

    private let headerLength = 1 + 4 + 8 // type + size + timestamp

    // MARK: - Public control

    func start(port: UInt16) {
        self.port = port
        Task {
            let cameraOk = await AVCaptureDevice.requestAccess(for: .video)
            if !cameraOk {
                await MainActor.run { self.statusText = "Camera permission denied" }
                return
            }
            await MainActor.run { self.statusText = "Starting..." }
            sessionQueue.async { [weak self] in
                self?.setupCapture()
            }
            startMotion()
            startListener()
        }
    }

    func stop() {
        sessionQueue.sync {
            self.captureSession.stopRunning()
            self.teardownCompression()
        }
        stopMotion()
        stopListener()
        DispatchQueue.main.async {
            self.isRunning = false
            self.clientConnected = false
            self.statusText = "Stopped"
        }
    }

    // MARK: - Capture

    private func setupCapture() {
        captureSession.beginConfiguration()
        captureSession.sessionPreset = .hd1280x720

        guard let device = AVCaptureDevice.default(.builtInWideAngleCamera, for: .video, position: .back),
              let input = try? AVCaptureDeviceInput(device: device) else {
            DispatchQueue.main.async { self.statusText = "No camera available" }
            return
        }

        if captureSession.canAddInput(input) {
            captureSession.addInput(input)
        }

        videoOutput.videoSettings = [
            kCVPixelBufferPixelFormatTypeKey as String: kCVPixelFormatType_420YpCbCr8BiPlanarFullRange
        ]
        videoOutput.alwaysDiscardsLateVideoFrames = true
        videoOutput.setSampleBufferDelegate(self, queue: sessionQueue)

        if captureSession.canAddOutput(videoOutput) {
            captureSession.addOutput(videoOutput)
        }

        if let connection = videoOutput.connection(with: .video),
           connection.isVideoOrientationSupported {
            connection.videoOrientation = .portrait
        }

        captureSession.commitConfiguration()
        captureSession.startRunning()
        DispatchQueue.main.async {
            self.isRunning = true
            self.statusText = "Capturing video + IMU"
        }
    }

    private func prepareCompressionIfNeeded(for pixelBuffer: CVPixelBuffer) {
        guard compressionSession == nil else { return }
        let width = Int32(CVPixelBufferGetWidth(pixelBuffer))
        let height = Int32(CVPixelBufferGetHeight(pixelBuffer))
        var session: VTCompressionSession?
        let status = VTCompressionSessionCreate(
            allocator: nil,
            width: width,
            height: height,
            codecType: kCMVideoCodecType_H264,
            encoderSpecification: nil,
            imageBufferAttributes: nil,
            compressedDataAllocator: nil,
            outputCallback: compressionOutputCallback,
            refcon: UnsafeMutableRawPointer(Unmanaged.passUnretained(self).toOpaque()),
            compressionSessionOut: &session
        )
        guard status == noErr, let session else {
            DispatchQueue.main.async { self.statusText = "Failed to create encoder" }
            return
        }

        VTSessionSetProperty(session, key: kVTCompressionPropertyKey_RealTime, value: kCFBooleanTrue)
        VTSessionSetProperty(session, key: kVTCompressionPropertyKey_ProfileLevel, value: kVTProfileLevel_H264_High_AutoLevel)
        VTSessionSetProperty(session, key: kVTCompressionPropertyKey_AllowFrameReordering, value: kCFBooleanFalse)
        VTSessionSetProperty(session, key: kVTCompressionPropertyKey_MaxKeyFrameInterval, value: 30 as CFTypeRef)
        VTSessionSetProperty(session, key: kVTCompressionPropertyKey_ExpectedFrameRate, value: 30 as CFTypeRef)
        VTSessionSetProperty(session, key: kVTCompressionPropertyKey_AverageBitRate, value: 5_000_000 as CFTypeRef)

        compressionSession = session
    }

    private func teardownCompression() {
        if let session = compressionSession {
            VTCompressionSessionInvalidate(session)
        }
        compressionSession = nil
    }

    // MARK: - Motion

    private func startMotion() {
        guard motionManager.isDeviceMotionAvailable else {
            DispatchQueue.main.async { self.statusText = "IMU not available" }
            return
        }
        motionManager.deviceMotionUpdateInterval = 1.0 / 200.0
        motionManager.showsDeviceMovementDisplay = true
        motionManager.startDeviceMotionUpdates(using: .xArbitraryCorrectedZVertical, to: motionQueue) { [weak self] motion, error in
            guard let self, let motion else { return }
            if let error {
                DispatchQueue.main.async { self.statusText = "IMU error: \(error.localizedDescription)" }
                return
            }
            self.sendIMU(motion: motion)
        }
    }

    private func stopMotion() {
        motionManager.stopDeviceMotionUpdates()
    }

    // MARK: - Networking

    private func startListener() {
        do {
            guard let nwPort = NWEndpoint.Port(rawValue: port) else {
                DispatchQueue.main.async { self.statusText = "Invalid port" }
                return
            }
            listener = try NWListener(using: .tcp, on: nwPort)
        } catch {
            DispatchQueue.main.async { self.statusText = "Listener failed: \(error.localizedDescription)" }
            return
        }

        listener?.newConnectionHandler = { [weak self] connection in
            guard let self else { return }
            self.connection?.cancel()
            self.connection = connection
            self.setupConnection(connection)
        }

        listener?.start(queue: networkQueue)
        DispatchQueue.main.async { self.statusText = "Waiting for host on port \(self.port)" }
    }

    private func setupConnection(_ connection: NWConnection) {
        parameterSetsSent = false
        connection.stateUpdateHandler = { [weak self] state in
            guard let self else { return }
            switch state {
            case .ready:
                DispatchQueue.main.async {
                    self.clientConnected = true
                    self.statusText = "Client connected"
                }
                self.listenForMessages(connection)
            case .failed(let error):
                DispatchQueue.main.async {
                    self.clientConnected = false
                    self.statusText = "Connection failed: \(error.localizedDescription)"
                }
            case .waiting(let error):
                DispatchQueue.main.async {
                    self.clientConnected = false
                    self.statusText = "Waiting: \(error.localizedDescription)"
                }
            case .cancelled:
                DispatchQueue.main.async {
                    self.clientConnected = false
                    self.statusText = "Connection cancelled"
                }
            default:
                break
            }
        }
        connection.start(queue: networkQueue)
    }

    private func listenForMessages(_ connection: NWConnection) {
        connection.receive(minimumIncompleteLength: 1, maximumLength: 64 * 1024) { [weak self] data, _, isComplete, error in
            guard let self else { return }
            if let data, !data.isEmpty {
                self.handleIncomingData(data)
            }
            if let error {
                DispatchQueue.main.async { self.statusText = "Receive error: \(error.localizedDescription)" }
                return
            }
            if !isComplete {
                self.listenForMessages(connection)
            }
        }
    }

    private func handleIncomingData(_ data: Data) {
        inboundBuffer.append(data)
        while inboundBuffer.count >= headerLength {
            // Safely copy size (UInt32 LE) to avoid alignment issues
            let sizeRange = inboundBuffer.startIndex + 1 ..< inboundBuffer.startIndex + 5
            var sizeValue: UInt32 = 0
            inboundBuffer[sizeRange].withUnsafeBytes { rawBuf in
                _ = Swift.min(4, rawBuf.count)
                memcpy(&sizeValue, rawBuf.baseAddress!, 4)
            }
            let size = UInt32(littleEndian: sizeValue)
            // basic sanity cap to avoid allocating huge payloads
            if size > 16 * 1024 * 1024 {
                inboundBuffer.removeAll()
                DispatchQueue.main.async {
                    self.statusText = "Dropped oversized packet"
                }
                break
            }
            let total = headerLength + Int(size)
            if inboundBuffer.count < total { break }

            let type = inboundBuffer[inboundBuffer.startIndex]
            let tsRange = inboundBuffer.startIndex + 5 ..< inboundBuffer.startIndex + 13
            var tsValue: UInt64 = 0
            inboundBuffer[tsRange].withUnsafeBytes { rawBuf in
                _ = Swift.min(8, rawBuf.count)
                memcpy(&tsValue, rawBuf.baseAddress!, 8)
            }
            let tsNs = UInt64(littleEndian: tsValue)
            let payloadRange = inboundBuffer.startIndex + headerLength ..< inboundBuffer.startIndex + total
            let payload = inboundBuffer[payloadRange]

            inboundBuffer.removeFirst(total)
            handleMessage(type: type, timestampNs: tsNs, payload: Data(payload))
        }
    }

    private func handleMessage(type: UInt8, timestampNs: UInt64, payload: Data) {
        switch type {
        case 0: // ping -> respond with pong carrying current timestamp
            sendPacket(type: 0, timestampNs: timestampNowNs(), payload: Data())
        default:
            // No other host->device messages expected
            break
        }
    }

    private func stopListener() {
        connection?.cancel()
        listener?.cancel()
        connection = nil
        listener = nil
        parameterSetsSent = false
    }

    // MARK: - Sending

    private func sendIMU(motion: CMDeviceMotion) {
        guard clientConnected else { return }
        var payload = Data(capacity: MemoryLayout<Float32>.size * 6)
        var ax = Float32(motion.userAcceleration.x)
        var ay = Float32(motion.userAcceleration.y)
        var az = Float32(motion.userAcceleration.z)
        var gx = Float32(motion.rotationRate.x)
        var gy = Float32(motion.rotationRate.y)
        var gz = Float32(motion.rotationRate.z)
        [ax, ay, az, gx, gy, gz].forEach { value in
            var le = value
            withUnsafeBytes(of: &le) { payload.append(contentsOf: $0) }
        }
        let tsNs = timestampNowNs()
        sendPacket(type: 2, timestampNs: tsNs, payload: payload)
    }

    private func sendVideoSampleBuffer(_ sampleBuffer: CMSampleBuffer) {
        guard let pixelBuffer = CMSampleBufferGetImageBuffer(sampleBuffer) else { return }
        prepareCompressionIfNeeded(for: pixelBuffer)
        guard let encoder = compressionSession else { return }
        let pts = CMTime(value: Int64(timestampNowNs()), timescale: CMTimeScale(1_000_000_000))
        var flags: VTEncodeInfoFlags = []
        VTCompressionSessionEncodeFrame(
            encoder,
            imageBuffer: pixelBuffer,
            presentationTimeStamp: pts,
            duration: .invalid,
            frameProperties: nil,
            sourceFrameRefcon: nil,
            infoFlagsOut: &flags
        )
    }

    fileprivate func sendParameterSetsIfNeeded(formatDescription: CMFormatDescription) {
        guard clientConnected, !parameterSetsSent else { return }
        var spsPointer: UnsafePointer<UInt8>?
        var spsLength: Int = 0
        var ppsPointer: UnsafePointer<UInt8>?
        var ppsLength: Int = 0
        var parameterSetCount: Int = 0

        let statusSPS = CMVideoFormatDescriptionGetH264ParameterSetAtIndex(
            formatDescription,
            parameterSetIndex: 0,
            parameterSetPointerOut: &spsPointer,
            parameterSetSizeOut: &spsLength,
            parameterSetCountOut: &parameterSetCount,
            nalUnitHeaderLengthOut: nil
        )
        let statusPPS = CMVideoFormatDescriptionGetH264ParameterSetAtIndex(
            formatDescription,
            parameterSetIndex: 1,
            parameterSetPointerOut: &ppsPointer,
            parameterSetSizeOut: &ppsLength,
            parameterSetCountOut: &parameterSetCount,
            nalUnitHeaderLengthOut: nil
        )

        guard statusSPS == noErr, statusPPS == noErr,
              let spsPointer, let ppsPointer else { return }

        var payload = Data()
        var spsLenBE = UInt32(spsLength).bigEndian
        var ppsLenBE = UInt32(ppsLength).bigEndian
        withUnsafeBytes(of: &spsLenBE) { payload.append(contentsOf: $0) }
        payload.append(UnsafeBufferPointer(start: spsPointer, count: spsLength))
        withUnsafeBytes(of: &ppsLenBE) { payload.append(contentsOf: $0) }
        payload.append(UnsafeBufferPointer(start: ppsPointer, count: ppsLength))

        let tsNs = timestampNowNs()
        sendPacket(type: 1, timestampNs: tsNs, payload: payload)
        parameterSetsSent = true
    }

    fileprivate func sendPacket(type: UInt8, timestampNs: UInt64, payload: Data) {
        guard let connection else { return }
        var packet = Data()
        packet.append(type)
        var size = UInt32(payload.count).littleEndian
        var ts = timestampNs.littleEndian
        withUnsafeBytes(of: &size) { packet.append(contentsOf: $0) }
        withUnsafeBytes(of: &ts) { packet.append(contentsOf: $0) }
        packet.append(payload)
        connection.send(content: packet, completion: .contentProcessed({ _ in }))
    }

    func timestampNowNs() -> UInt64 {
        return UInt64(CACurrentMediaTime() * 1_000_000_000)
    }
}

// MARK: - AVCaptureVideoDataOutputSampleBufferDelegate

extension StreamingManager: AVCaptureVideoDataOutputSampleBufferDelegate {
    func captureOutput(_ output: AVCaptureOutput, didOutput sampleBuffer: CMSampleBuffer, from connection: AVCaptureConnection) {
        sendVideoSampleBuffer(sampleBuffer)
    }
}

// MARK: - H.264 callback

private let compressionOutputCallback: VTCompressionOutputCallback = { outputCallbackRefCon, sourceFrameRefCon, status, infoFlags, sampleBuffer in
    guard status == noErr,
          let refCon = outputCallbackRefCon,
          let sampleBuffer else { return }
    let streamingManager = Unmanaged<StreamingManager>.fromOpaque(refCon).takeUnretainedValue()

    if let formatDesc = CMSampleBufferGetFormatDescription(sampleBuffer) {
        streamingManager.sendParameterSetsIfNeeded(formatDescription: formatDesc)
    }

    guard let dataBuffer = CMSampleBufferGetDataBuffer(sampleBuffer) else { return }
    var length: Int = 0
    var totalLength: Int = 0
    var dataPointer: UnsafeMutablePointer<Int8>?
    let result = CMBlockBufferGetDataPointer(dataBuffer, atOffset: 0, lengthAtOffsetOut: &length, totalLengthOut: &totalLength, dataPointerOut: &dataPointer)
    guard result == kCMBlockBufferNoErr, let dataPointer else { return }

    let timestamp = streamingManager.timestampNowNs()
    let payload = Data(bytes: dataPointer, count: totalLength)
    streamingManager.sendPacket(type: 1, timestampNs: timestamp, payload: payload)
}
