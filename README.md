# Gemini Live WebRTC Bot

A real-time voice and video bot integration using Google's Gemini Live API and WebRTC. This application demonstrates how to stream audio and video between a web client and a Go backend, which then communicates with the Gemini Multimodal Live API.

## Features

- **Real-time Voice Interaction**: Talk to Gemini naturally with low latency.
- **WebRTC Streaming**: Uses WebRTC for robust audio and video streaming.
- **Video & Screen Recording**: Record your camera or screen during the session.
- **Gemini Live API Integration**: Leverages the `google.golang.org/genai` SDK for bidirectional streaming.
- **Modern UI**: Clean and responsive web interface.

## Prerequisites

- [Go](https://go.dev/dl/) 1.21 or higher.
- A Google Cloud Project with the Gemini API enabled.
- An API Key for Gemini.

## Installation

1. Clone the repository:

   ```bash
   git clone <repository-url>
   cd gemini-live-bot
   ```

2. Install dependencies:
   ```bash
   go mod download
   ```

## Usage

1. Start the server:

   ```bash
   go run main.go
   ```

2. Open your browser and navigate to:
   `http://localhost:8080`

3. Enter your **Gemini API Key** in the input field.

4. Click **Start Call** to begin the session. Allow microphone and camera permissions when prompted.

## Project Structure

- `main.go`: The main Go server handling WebRTC signaling, WebSocket connections, and Gemini API integration.
- `public/index.html`: The frontend client with WebRTC logic and UI.
- `recordings/`: Directory where audio and video recordings are saved.

## Technologies

- **Backend**: Go (Golang)
- **AI SDK**: `google.golang.org/genai`
- **WebRTC**: `github.com/pion/webrtc/v3`
- **WebSocket**: `github.com/gorilla/websocket`
- **Frontend**: HTML5, JavaScript, CSS

## Notes

- Ensure your API key has access to the `gemini-2.5-flash-native-audio-preview-12-2025` model (or update the model name in `main.go` if needed).
- The application runs on port `8080` by default.
