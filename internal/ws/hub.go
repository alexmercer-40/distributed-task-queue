package ws

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

const pubsubChannel = "taskqueue:ws-events"

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

type Hub struct {
	clients     map[*websocket.Conn]bool
	mu          sync.RWMutex
	redisClient *redis.Client
}

func NewHub(redisClient *redis.Client) *Hub {
	h := &Hub{
		clients:     make(map[*websocket.Conn]bool),
		redisClient: redisClient,
	}
	if redisClient != nil {
		go h.subscribeToRedis()
	}
	return h
}

// subscribeToRedis listens for events published by any instance and
// forwards them to locally connected WebSocket clients.
func (h *Hub) subscribeToRedis() {
	ctx := context.Background()
	sub := h.redisClient.Subscribe(ctx, pubsubChannel)
	defer sub.Close()

	ch := sub.Channel()
	for msg := range ch {
		h.broadcastLocal([]byte(msg.Payload))
	}
}

func (h *Hub) HandleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade error: %v", err)
		return
	}

	h.mu.Lock()
	h.clients[conn] = true
	h.mu.Unlock()

	log.Printf("WebSocket client connected (%d total)", len(h.clients))

	go func() {
		defer func() {
			h.mu.Lock()
			delete(h.clients, conn)
			h.mu.Unlock()
			conn.Close()
			log.Printf("WebSocket client disconnected (%d total)", len(h.clients))
		}()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				break
			}
		}
	}()
}

// Broadcast publishes an event to Redis Pub/Sub so every instance
// forwards it to its local WebSocket clients.
func (h *Hub) Broadcast(data interface{}) {
	msg, err := json.Marshal(data)
	if err != nil {
		return
	}

	if h.redisClient != nil {
		if err := h.redisClient.Publish(context.Background(), pubsubChannel, msg).Err(); err != nil {
			log.Printf("WebSocket: Redis publish failed, falling back to local: %v", err)
			h.broadcastLocal(msg)
		}
		return
	}

	h.broadcastLocal(msg)
}

// broadcastLocal sends a message to all locally connected WebSocket clients.
func (h *Hub) broadcastLocal(msg []byte) {
	h.mu.RLock()
	clients := make([]*websocket.Conn, 0, len(h.clients))
	for conn := range h.clients {
		clients = append(clients, conn)
	}
	h.mu.RUnlock()

	var failed []*websocket.Conn
	for _, conn := range clients {
		if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
			failed = append(failed, conn)
		}
	}

	if len(failed) > 0 {
		h.mu.Lock()
		for _, conn := range failed {
			delete(h.clients, conn)
			conn.Close()
		}
		h.mu.Unlock()
	}
}

func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}
