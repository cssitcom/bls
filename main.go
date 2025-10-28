package main

import (
	"html/template"
	"log"
	"net/http"
	"sync"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

// Session represents a therapy session
type Session struct {
	ID        string
	State     *SessionState
	Therapist *websocket.Conn
	Clients   map[*websocket.Conn]bool
	mu        sync.RWMutex
}

// SessionState holds the current state of the ball
type SessionState struct {
	Active   bool    `json:"active"`
	Speed    float64 `json:"speed"`    // pixels per frame
	Color    string  `json:"color"`    // hex color
	Position float64 `json:"position"` // 0 to 1 (left to right)
	mu       sync.RWMutex
}

// Message types for WebSocket communication
type WSMessage struct {
	Type    string                 `json:"type"`
	Payload map[string]interface{} `json:"payload,omitempty"`
}

var (
	sessions = make(map[string]*Session)
	sessMu   sync.RWMutex
	upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true // Allow all origins for simplicity
		},
	}
)

func main() {
	http.HandleFunc("/", homeHandler)
	http.HandleFunc("/therapist", therapistHandler)
	http.HandleFunc("/client/", clientHandler)
	http.HandleFunc("/ws/therapist", therapistWSHandler)
	http.HandleFunc("/ws/client/", clientWSHandler)

	log.Println("Server starting on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func homeHandler(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/therapist", http.StatusSeeOther)
}

func therapistHandler(w http.ResponseWriter, r *http.Request) {
	sessionID := uuid.New().String()

	sessMu.Lock()
	sessions[sessionID] = &Session{
		ID: sessionID,
		State: &SessionState{
			Active:   false,
			Speed:    2.0,
			Color:    "#4F46E5", // indigo
			Position: 0.5,
		},
		Clients: make(map[*websocket.Conn]bool),
	}
	sessMu.Unlock()

	tmpl := template.Must(template.New("therapist").Parse(therapistTemplate))
	data := map[string]string{
		"SessionID": sessionID,
		"ClientURL": "http://" + r.Host + "/client/" + sessionID,
	}
	tmpl.Execute(w, data)
}

func clientHandler(w http.ResponseWriter, r *http.Request) {
	sessionID := r.URL.Path[len("/client/"):]

	sessMu.RLock()
	_, exists := sessions[sessionID]
	sessMu.RUnlock()

	if !exists {
		http.Error(w, "Session not found", http.StatusNotFound)
		return
	}

	tmpl := template.Must(template.New("client").Parse(clientTemplate))
	data := map[string]string{
		"SessionID": sessionID,
	}
	tmpl.Execute(w, data)
}

func therapistWSHandler(w http.ResponseWriter, r *http.Request) {
	sessionID := r.URL.Query().Get("session")

	sessMu.RLock()
	session, exists := sessions[sessionID]
	sessMu.RUnlock()

	if !exists {
		http.Error(w, "Session not found", http.StatusNotFound)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Upgrade error:", err)
		return
	}

	session.mu.Lock()
	session.Therapist = conn
	session.mu.Unlock()

	// Send initial state
	session.State.mu.RLock()
	initialState := WSMessage{
		Type: "state",
		Payload: map[string]interface{}{
			"active":   session.State.Active,
			"speed":    session.State.Speed,
			"color":    session.State.Color,
			"position": session.State.Position,
		},
	}
	session.State.mu.RUnlock()
	conn.WriteJSON(initialState)

	// Handle therapist messages
	for {
		var msg WSMessage
		err := conn.ReadJSON(&msg)
		if err != nil {
			log.Println("Read error:", err)
			break
		}

		handleTherapistMessage(session, &msg)
	}

	session.mu.Lock()
	session.Therapist = nil
	session.mu.Unlock()
	conn.Close()
}

func clientWSHandler(w http.ResponseWriter, r *http.Request) {
	sessionID := r.URL.Path[len("/ws/client/"):]

	sessMu.RLock()
	session, exists := sessions[sessionID]
	sessMu.RUnlock()

	if !exists {
		http.Error(w, "Session not found", http.StatusNotFound)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("Upgrade error:", err)
		return
	}

	session.mu.Lock()
	session.Clients[conn] = true
	session.mu.Unlock()

	// Send initial state
	session.State.mu.RLock()
	initialState := WSMessage{
		Type: "state",
		Payload: map[string]interface{}{
			"active":   session.State.Active,
			"speed":    session.State.Speed,
			"color":    session.State.Color,
			"position": session.State.Position,
		},
	}
	session.State.mu.RUnlock()
	conn.WriteJSON(initialState)

	// Keep connection alive and handle pings
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}

	session.mu.Lock()
	delete(session.Clients, conn)
	session.mu.Unlock()
	conn.Close()
}

func handleTherapistMessage(session *Session, msg *WSMessage) {
	session.State.mu.Lock()

	switch msg.Type {
	case "toggle":
		session.State.Active = !session.State.Active
	case "setSpeed":
		if speed, ok := msg.Payload["speed"].(float64); ok {
			session.State.Speed = speed
		}
	case "setColor":
		if color, ok := msg.Payload["color"].(string); ok {
			session.State.Color = color
		}
	}

	// Create broadcast message
	broadcastMsg := WSMessage{
		Type: "state",
		Payload: map[string]interface{}{
			"active":   session.State.Active,
			"speed":    session.State.Speed,
			"color":    session.State.Color,
			"position": session.State.Position,
		},
	}
	session.State.mu.Unlock()

	// Broadcast to all clients
	session.mu.RLock()
	for client := range session.Clients {
		client.WriteJSON(broadcastMsg)
	}
	session.mu.RUnlock()

	// Send back to therapist
	session.mu.RLock()
	if session.Therapist != nil {
		session.Therapist.WriteJSON(broadcastMsg)
	}
	session.mu.RUnlock()
}

const therapistTemplate = `<!DOCTYPE html>
<html>
<head>
    <title>EMDR Therapist View</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            background: #f3f4f6;
            padding: 20px;
        }
        .container {
            max-width: 1200px;
            margin: 0 auto;
        }
        .header {
            background: white;
            padding: 20px;
            border-radius: 12px;
            margin-bottom: 20px;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }
        .header h1 {
            font-size: 24px;
            margin-bottom: 10px;
            color: #1f2937;
        }
        .session-info {
            background: #eff6ff;
            padding: 12px;
            border-radius: 8px;
            margin-top: 12px;
        }
        .session-info p {
            font-size: 14px;
            color: #1e40af;
            margin-bottom: 8px;
        }
        .client-url {
            font-family: monospace;
            background: white;
            padding: 8px;
            border-radius: 4px;
            word-break: break-all;
            color: #4f46e5;
        }
        .main-content {
            display: grid;
            grid-template-columns: 1fr 300px;
            gap: 20px;
        }
        .preview {
            background: white;
            border-radius: 12px;
            padding: 20px;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }
        .preview h2 {
            font-size: 18px;
            margin-bottom: 15px;
            color: #1f2937;
        }
        .canvas-container {
            background: #000;
            height: 400px;
            border-radius: 8px;
            position: relative;
            overflow: hidden;
        }
        .ball {
            position: absolute;
            width: 40px;
            height: 40px;
            border-radius: 50%;
            top: 50%;
            transform: translateY(-50%);
            transition: left 0.016s linear;
        }
        .controls {
            background: white;
            border-radius: 12px;
            padding: 20px;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }
        .controls h2 {
            font-size: 18px;
            margin-bottom: 15px;
            color: #1f2937;
        }
        .control-group {
            margin-bottom: 20px;
        }
        .control-group label {
            display: block;
            font-size: 14px;
            font-weight: 500;
            margin-bottom: 8px;
            color: #374151;
        }
        button {
            width: 100%;
            padding: 12px;
            border: none;
            border-radius: 8px;
            font-size: 16px;
            font-weight: 600;
            cursor: pointer;
            transition: all 0.2s;
        }
        .btn-primary {
            background: #4f46e5;
            color: white;
        }
        .btn-primary:hover {
            background: #4338ca;
        }
        .btn-primary.active {
            background: #dc2626;
        }
        .btn-primary.active:hover {
            background: #b91c1c;
        }
        input[type="range"] {
            width: 100%;
            height: 6px;
            border-radius: 3px;
            background: #e5e7eb;
            outline: none;
            -webkit-appearance: none;
        }
        input[type="range"]::-webkit-slider-thumb {
            -webkit-appearance: none;
            width: 18px;
            height: 18px;
            border-radius: 50%;
            background: #4f46e5;
            cursor: pointer;
        }
        input[type="range"]::-moz-range-thumb {
            width: 18px;
            height: 18px;
            border-radius: 50%;
            background: #4f46e5;
            cursor: pointer;
            border: none;
        }
        .value-display {
            text-align: right;
            font-size: 14px;
            color: #6b7280;
            margin-top: 4px;
        }
        .color-picker {
            display: flex;
            gap: 8px;
            flex-wrap: wrap;
        }
        .color-option {
            width: 40px;
            height: 40px;
            border-radius: 8px;
            cursor: pointer;
            border: 3px solid transparent;
            transition: all 0.2s;
        }
        .color-option:hover {
            transform: scale(1.1);
        }
        .color-option.active {
            border-color: #1f2937;
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🧠 EMDR Therapist Controls</h1>
            <div class="session-info">
                <p><strong>Share this link with your client:</strong></p>
                <div class="client-url">{{.ClientURL}}</div>
            </div>
        </div>
        
        <div class="main-content">
            <div class="preview">
                <h2>Client Preview</h2>
                <div class="canvas-container">
                    <div class="ball" id="ball"></div>
                </div>
            </div>
            
            <div class="controls">
                <h2>Controls</h2>
                
                <div class="control-group">
                    <button class="btn-primary" id="toggleBtn">Start</button>
                </div>
                
                <div class="control-group">
                    <label>Speed</label>
                    <input type="range" id="speedSlider" min="5" max="30" step="0.1" value="5">
                    <div class="value-display" id="speedValue">5.0</div>
                </div>
                
                <div class="control-group">
                    <label>Ball Color</label>
                    <div class="color-picker">
                        <div class="color-option active" data-color="#4F46E5" style="background:#4F46E5"></div>
                        <div class="color-option" data-color="#DC2626" style="background:#DC2626"></div>
                        <div class="color-option" data-color="#16A34A" style="background:#16A34A"></div>
                        <div class="color-option" data-color="#CA8A04" style="background:#CA8A04"></div>
                        <div class="color-option" data-color="#9333EA" style="background:#9333EA"></div>
                        <div class="color-option" data-color="#0891B2" style="background:#0891B2"></div>
                    </div>
                </div>
            </div>
        </div>
    </div>

    <script>
        const sessionID = "{{.SessionID}}";
        const ws = new WebSocket("ws://" + window.location.host + "/ws/therapist?session=" + sessionID);
        
        let state = {
            active: false,
            speed: 5.0,
            color: "#4F46E5",
            position: 0.5
        };
        
        let direction = 1;
        let animationFrame;
        
        const ball = document.getElementById("ball");
        const toggleBtn = document.getElementById("toggleBtn");
        const speedSlider = document.getElementById("speedSlider");
        const speedValue = document.getElementById("speedValue");
        const colorOptions = document.querySelectorAll(".color-option");
        
        ws.onmessage = (event) => {
            const msg = JSON.parse(event.data);
            if (msg.type === "state") {
                state = msg.payload;
                updateUI();
            }
        };
        
        function updateUI() {
            ball.style.backgroundColor = state.color;
            toggleBtn.textContent = state.active ? "Stop" : "Start";
            toggleBtn.classList.toggle("active", state.active);
            speedSlider.value = state.speed;
            speedValue.textContent = state.speed.toFixed(1);
            
            colorOptions.forEach(opt => {
                opt.classList.toggle("active", opt.dataset.color === state.color);
            });
            
            if (state.active && !animationFrame) {
                animate();
            } else if (!state.active && animationFrame) {
                cancelAnimationFrame(animationFrame);
                animationFrame = null;
            }
        }
        
        function animate() {
            const container = ball.parentElement;
            const maxX = container.offsetWidth - ball.offsetWidth;
            
            state.position += (direction * state.speed) / 1000;
            
            if (state.position >= 1) {
                state.position = 1;
                direction = -1;
            } else if (state.position <= 0) {
                state.position = 0;
                direction = 1;
            }
            
            ball.style.left = (state.position * maxX) + "px";
            
            if (state.active) {
                animationFrame = requestAnimationFrame(animate);
            }
        }
        
        toggleBtn.addEventListener("click", () => {
            ws.send(JSON.stringify({ type: "toggle" }));
        });
        
        speedSlider.addEventListener("input", (e) => {
            const speed = parseFloat(e.target.value);
            ws.send(JSON.stringify({ 
                type: "setSpeed", 
                payload: { speed } 
            }));
        });
        
        colorOptions.forEach(opt => {
            opt.addEventListener("click", () => {
                const color = opt.dataset.color;
                ws.send(JSON.stringify({ 
                    type: "setColor", 
                    payload: { color } 
                }));
            });
        });
    </script>
</body>
</html>`

const clientTemplate = `<!DOCTYPE html>
<html>
<head>
    <title>EMDR Session</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
            background: #000;
            overflow: hidden;
            width: 100vw;
            height: 100vh;
        }
        .canvas-container {
            width: 100%;
            height: 100%;
            position: relative;
        }
        .ball {
            position: absolute;
            width: 60px;
            height: 60px;
            border-radius: 50%;
            top: 50%;
            transform: translateY(-50%);
            transition: left 0.016s linear;
            box-shadow: 0 0 20px rgba(255,255,255,0.3);
        }
    </style>
</head>
<body>
    <div class="canvas-container">
        <div class="ball" id="ball"></div>
    </div>

    <script>
        const sessionID = "{{.SessionID}}";
        const ws = new WebSocket("ws://" + window.location.host + "/ws/client/" + sessionID);
        
        let state = {
            active: false,
            speed: 5.0,
            color: "#4F46E5",
            position: 0.5
        };
        
        let direction = 1;
        let animationFrame;
        
        const ball = document.getElementById("ball");
        
        ws.onmessage = (event) => {
            const msg = JSON.parse(event.data);
            if (msg.type === "state") {
                state = msg.payload;
                updateBall();
            }
        };
        
        function updateBall() {
            ball.style.backgroundColor = state.color;
            
            if (state.active && !animationFrame) {
                animate();
            } else if (!state.active && animationFrame) {
                cancelAnimationFrame(animationFrame);
                animationFrame = null;
            }
        }
        
        function animate() {
            const container = ball.parentElement;
            const maxX = container.offsetWidth - ball.offsetWidth;
            
            state.position += (direction * state.speed) / 1000;
            
            if (state.position >= 1) {
                state.position = 1;
                direction = -1;
            } else if (state.position <= 0) {
                state.position = 0;
                direction = 1;
            }
            
            ball.style.left = (state.position * maxX) + "px";
            
            if (state.active) {
                animationFrame = requestAnimationFrame(animate);
            }
        }
        
        // Keep connection alive
        setInterval(() => {
            if (ws.readyState === WebSocket.OPEN) {
                ws.send("ping");
            }
        }, 30000);
    </script>
</body>
</html>`
