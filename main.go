package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v3"
	"github.com/pion/webrtc/v3/pkg/media/ivfwriter"
	"github.com/pion/webrtc/v3/pkg/media/oggwriter"
	"google.golang.org/genai"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type RecordingSession struct {
	PeerConnection *webrtc.PeerConnection
	VideoWriter    *ivfwriter.IVFWriter
	AudioFile      *os.File
	GeminiClient   *genai.Client
	GeminiSession  *genai.Session
	Mutex          sync.Mutex
}

var (
	sessions      = make(map[string]*RecordingSession)
	sessionsMutex sync.Mutex
)

func init() {
	os.MkdirAll("recordings/video", 0755)
	os.MkdirAll("recordings/screen", 0755)
	os.MkdirAll("recordings/audio", 0755)
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Println("WebSocket upgrade error:", err)
		return
	}
	defer conn.Close()

	sessionID := time.Now().Format("20060102150405")
	session := &RecordingSession{}
	sessionsMutex.Lock()
	sessions[sessionID] = session
	sessionsMutex.Unlock()

	for {
		var msg map[string]interface{}
		if err := conn.ReadJSON(&msg); err != nil {
			fmt.Println("WebSocket read error:", err)
			break
		}

		msgType := msg["type"].(string)

		switch msgType {
		case "offer":
			handleOffer(conn, msg["sdp"].(string), sessionID, session)
		case "ice-candidate":
			handleICECandidate(session, msg)
		case "init-gemini":
			apiKey := msg["apiKey"].(string)
			initGeminiSession(session, sessionID, apiKey, conn)
		case "send-message":
			text := msg["text"].(string)
			sendGeminiMessage(session, text, conn)
		case "audio-chunk":
			data := msg["data"].(string)
			sendGeminiAudio(session, data, conn)
		case "start-recording":
			recType := msg["recordType"].(string)
			startRecording(session, sessionID, recType)
		case "stop-recording":
			stopRecording(session)
		}
	}

	cleanup(sessionID, session)
}

func handleOffer(conn *websocket.Conn, sdp string, sessionID string, session *RecordingSession) {
	peerConnection, err := webrtc.NewPeerConnection(webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{
				URLs: []string{"stun:stun.l.google.com:19302"},
			},
		},
	})
	if err != nil {
		fmt.Println("PeerConnection creation error:", err)
		return
	}

	session.PeerConnection = peerConnection

	// Handle incoming tracks
	peerConnection.OnTrack(func(tr *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		fmt.Printf("Track received: %s %s\n", tr.Kind(), tr.Codec().MimeType)

		if tr.Kind() == webrtc.RTPCodecTypeVideo {
			go saveVideoTrack(tr, sessionID)
		} else if tr.Kind() == webrtc.RTPCodecTypeAudio {
			go saveAudioTrack(tr, sessionID)
		}
	})

	// Handle ICE candidates
	peerConnection.OnICECandidate(func(candidate *webrtc.ICECandidate) {
		if candidate != nil {
			candidate_json := map[string]interface{}{
				"type":      "ice-candidate",
				"candidate": candidate.ToJSON(),
			}
			conn.WriteJSON(candidate_json)
		}
	})

	// Set remote description
	offer := webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer,
		SDP:  sdp,
	}
	peerConnection.SetRemoteDescription(offer)

	// Create and send answer
	answer, err := peerConnection.CreateAnswer(nil)
	if err != nil {
		fmt.Println("Answer creation error:", err)
		return
	}

	peerConnection.SetLocalDescription(answer)

	response := map[string]interface{}{
		"type": "answer",
		"sdp":  answer.SDP,
	}
	conn.WriteJSON(response)
}

func handleICECandidate(session *RecordingSession, msg map[string]interface{}) {
	if session.PeerConnection == nil {
		return
	}

	candidateData := msg["candidate"].(map[string]interface{})
	sdpMLineIndex := uint16(candidateData["sdpMLineIndex"].(float64))
	sdpMid := candidateData["sdpMid"].(string)
	usernameFragment := ""

	candidate := webrtc.ICECandidateInit{
		Candidate:        candidateData["candidate"].(string),
		SDPMLineIndex:    &sdpMLineIndex,
		SDPMid:           &sdpMid,
		UsernameFragment: &usernameFragment,
	}

	session.PeerConnection.AddICECandidate(candidate)
}

func initGeminiSession(session *RecordingSession, sessionID string, apiKey string, conn *websocket.Conn) {
	ctx := context.Background()
	client, err := genai.NewClient(ctx, &genai.ClientConfig{
		APIKey:  apiKey,
		Backend: genai.BackendGeminiAPI,
	})
	if err != nil {
		fmt.Println("Failed to create Gemini client:", err)
		conn.WriteJSON(map[string]interface{}{
			"type":  "error",
			"error": "Failed to create Gemini client",
		})
		return
	}

	model := "gemini-2.5-flash-native-audio-preview-12-2025"
	fmt.Printf("Connecting to Gemini Live with model: %s\n", model)
	geminiSession, err := client.Live.Connect(ctx, model, &genai.LiveConnectConfig{
		ResponseModalities: []genai.Modality{"AUDIO"},
	})
	if err != nil {
		fmt.Println("Failed to connect to Gemini Live:", err)
		conn.WriteJSON(map[string]interface{}{
			"type":  "error",
			"error": "Failed to connect to Gemini Live",
		})
		return
	}

	session.Mutex.Lock()
	session.GeminiClient = client
	session.GeminiSession = geminiSession
	session.Mutex.Unlock()

	// Start background receiver
	go func() {
		for {
			msg, err := geminiSession.Receive()
			if err != nil {
				fmt.Println("Gemini receive error:", err)
				conn.WriteJSON(map[string]interface{}{
					"type":  "error",
					"error": "Gemini disconnected: " + err.Error(),
				})
				session.Mutex.Lock()
				if session.GeminiSession == geminiSession {
					session.GeminiSession = nil
				}
				session.Mutex.Unlock()
				return
			}

			if msg.ServerContent != nil && msg.ServerContent.ModelTurn != nil {
				for _, part := range msg.ServerContent.ModelTurn.Parts {
					if part.Text != "" {
						conn.WriteJSON(map[string]interface{}{
							"type":    "bot-message",
							"message": part.Text,
						})
					}
					if part.InlineData != nil {
						conn.WriteJSON(map[string]interface{}{
							"type": "bot-audio",
							"data": base64.StdEncoding.EncodeToString(part.InlineData.Data),
						})
					}
				}
			}
		}
	}()

	response := map[string]interface{}{
		"type":    "gemini-initialized",
		"message": "Gemini session initialized successfully via SDK",
	}
	conn.WriteJSON(response)
	fmt.Printf("Gemini session initialized for session %s\n", sessionID)
}

func sendGeminiMessage(session *RecordingSession, userText string, conn *websocket.Conn) {
	session.Mutex.Lock()
	geminiSession := session.GeminiSession
	session.Mutex.Unlock()

	if geminiSession == nil {
		conn.WriteJSON(map[string]interface{}{
			"type":  "error",
			"error": "Gemini session not initialized",
		})
		return
	}

	err := geminiSession.SendRealtimeInput(genai.LiveRealtimeInput{
		Text: userText,
	})

	if err != nil {
		fmt.Println("Failed to send message to Gemini:", err)
		conn.WriteJSON(map[string]interface{}{
			"type":  "error",
			"error": "Failed to send message to Gemini",
		})
	}
}

func sendGeminiAudio(session *RecordingSession, base64Data string, conn *websocket.Conn) {
	session.Mutex.Lock()
	geminiSession := session.GeminiSession
	session.Mutex.Unlock()

	if geminiSession == nil {
		return
	}

	data, err := base64.StdEncoding.DecodeString(base64Data)
	if err != nil {
		fmt.Println("Failed to decode audio data:", err)
		return
	}

	err = geminiSession.SendRealtimeInput(genai.LiveRealtimeInput{
		Audio: &genai.Blob{
			Data:     data,
			MIMEType: "audio/pcm;rate=16000",
		},
	})

	if err != nil {
		fmt.Println("Failed to send audio to Gemini:", err)
		if err.Error() == "websocket: close sent" {
			session.Mutex.Lock()
			if session.GeminiSession == geminiSession {
				session.GeminiSession = nil
			}
			session.Mutex.Unlock()
		}
	}
}

func saveVideoTrack(track *webrtc.TrackRemote, sessionID string) {
	filename := filepath.Join("recordings/video", sessionID+".ivf")
	file, err := os.Create(filename)
	if err != nil {
		fmt.Println("Video file creation error:", err)
		return
	}
	defer file.Close()

	writer, err := ivfwriter.New(filename)
	if err != nil {
		fmt.Println("IVF writer error:", err)
		return
	}
	defer writer.Close()

	for {
		rtpPacket, _, err := track.ReadRTP()
		if err != nil {
			fmt.Println("Track read error:", err)
			return
		}

		if err := writer.WriteRTP(rtpPacket); err != nil {
			fmt.Println("Write error:", err)
			return
		}
	}
}

func saveAudioTrack(track *webrtc.TrackRemote, sessionID string) {
	filename := filepath.Join("recordings/audio", sessionID+".ogg")
	writer, err := oggwriter.New(filename, 48000, 2)
	if err != nil {
		fmt.Println("Audio file creation error:", err)
		return
	}
	defer writer.Close()

	for {
		rtpPacket, _, err := track.ReadRTP()
		if err != nil && err != io.EOF {
			fmt.Println("Track read error:", err)
			return
		}

		if err := writer.WriteRTP(rtpPacket); err != nil {
			fmt.Println("File write error:", err)
			return
		}
	}
}

func startRecording(session *RecordingSession, sessionID, recType string) {
	fmt.Printf("Starting %s recording for session %s\n", recType, sessionID)
}

func stopRecording(session *RecordingSession) {
	if session.PeerConnection != nil {
		session.PeerConnection.Close()
		session.PeerConnection = nil
	}
	session.Mutex.Lock()
	if session.GeminiSession != nil {
		session.GeminiSession.Close()
		session.GeminiSession = nil
	}
	session.Mutex.Unlock()
	if session.VideoWriter != nil {
		session.VideoWriter.Close()
	}
	if session.AudioFile != nil {
		session.AudioFile.Close()
	}
}

func cleanup(sessionID string, session *RecordingSession) {
	stopRecording(session)
	sessionsMutex.Lock()
	delete(sessions, sessionID)
	sessionsMutex.Unlock()
	fmt.Printf("Session %s cleaned up\n", sessionID)
}

func handleRecordings(w http.ResponseWriter, r *http.Request) {
	recType := r.URL.Query().Get("type")
	filename := r.URL.Query().Get("file")

	path := filepath.Join("recordings", recType, filename)

	file, err := os.Open(path)
	if err != nil {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}
	defer file.Close()

	w.Header().Set("Content-Type", "video/webm")
	io.Copy(w, file)
}

func handleListRecordings(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	videoDir := "recordings/video"
	files, err := os.ReadDir(videoDir)
	if err != nil {
		fmt.Fprintf(w, `{"error":"Unable to read directory"}`)
		return
	}

	fmt.Fprintf(w, `{"recordings":[`)
	for i, file := range files {
		if i > 0 {
			fmt.Fprintf(w, ",")
		}
		fmt.Fprintf(w, `{"name":"%s","size":%d}`, file.Name(), 0)
	}
	fmt.Fprintf(w, `]}`)
}

func handleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	recType := r.URL.Query().Get("type")
	if recType == "" {
		recType = "video"
	}

	err := r.ParseMultipartForm(100 * 1024 * 1024) // 100MB limit
	if err != nil {
		http.Error(w, "Failed to parse form", http.StatusBadRequest)
		return
	}

	file, header, err := r.FormFile("file")
	if err != nil {
		http.Error(w, "Failed to get file", http.StatusBadRequest)
		return
	}
	defer file.Close()

	filepath := filepath.Join("recordings", recType, header.Filename)
	out, err := os.Create(filepath)
	if err != nil {
		http.Error(w, "Failed to create file", http.StatusInternalServerError)
		return
	}
	defer out.Close()

	io.Copy(out, file)

	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"status":"success","file":"%s"}`, header.Filename)
}

func main() {
	http.HandleFunc("/ws", handleWebSocket)
	http.HandleFunc("/recordings", handleRecordings)
	http.HandleFunc("/list-recordings", handleListRecordings)
	http.HandleFunc("/api/upload", handleUpload)

	http.Handle("/", http.FileServer(http.Dir("public")))

	fmt.Println("Server running on :8080")
	http.ListenAndServe(":8080", nil)
}
