//
//  ContentView.swift
//  SlamRouter
//
//  Created by wuji zhang on 2025/12/13.
//

import SwiftUI

struct ContentView: View {
    @StateObject private var streamer = StreamingManager()
    @State private var portText = "5000"

    var body: some View {
        VStack(spacing: 20) {
            VStack(alignment: .leading, spacing: 8) {
                Text("USB SLAM Router")
                    .font(.title2.weight(.semibold))
                Text("Start the server, then on your Mac run: iproxy 5000 5000")
                    .font(.caption)
                    .foregroundStyle(.secondary)
            }

            HStack {
                Text("Port")
                TextField("5000", text: $portText)
                    .keyboardType(.numberPad)
                    .textFieldStyle(.roundedBorder)
                    .frame(width: 100)
            }

            VStack(spacing: 12) {
                Button(action: toggleStreaming) {
                    Text(streamer.isRunning ? "Stop Streaming" : "Start Streaming")
                        .frame(maxWidth: .infinity)
                        .padding()
                        .background(streamer.isRunning ? Color.red.opacity(0.9) : Color.blue.opacity(0.9))
                        .foregroundStyle(.white)
                        .cornerRadius(10)
                }

                HStack {
                    Circle()
                        .fill(streamer.clientConnected ? Color.green : Color.gray)
                        .frame(width: 12, height: 12)
                    Text(streamer.clientConnected ? "Client connected" : "Waiting for client")
                        .font(.subheadline)
                        .foregroundStyle(.secondary)
                }
            }

            VStack(alignment: .leading, spacing: 6) {
                Text("Status")
                    .font(.headline)
                Text(streamer.statusText)
                    .font(.subheadline)
            }

            Spacer()
        }
        .padding()
    }

    private func toggleStreaming() {
        if streamer.isRunning {
            streamer.stop()
        } else {
            let port = UInt16(portText) ?? 5000
            streamer.start(port: port)
        }
    }
}

#Preview {
    ContentView()
}
