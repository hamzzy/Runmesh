package api

import (
	"log"
	"sync"

	"github.com/gorilla/websocket"
)

// Client represents a connected dashboard user.
type Client struct {
	conn *websocket.Conn
	send chan []byte
}

// Broadcaster manages active WebSocket connections for real-time updates.
type Broadcaster struct {
	clients    map[*Client]bool
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client
	mu         sync.RWMutex
}

func NewBroadcaster() *Broadcaster {
	return &Broadcaster{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan []byte),
		register:   make(chan *Client),
		unregister: make(chan *Client),
	}
}

func (b *Broadcaster) Run() {
	for {
		select {
		case client := <-b.register:
			b.mu.Lock()
			b.clients[client] = true
			b.mu.Unlock()
			log.Printf("WS: Client registered. Total: %d", len(b.clients))

		case client := <-b.unregister:
			b.mu.Lock()
			if _, ok := b.clients[client]; ok {
				delete(b.clients, client)
				close(client.send)
			}
			b.mu.Unlock()
			log.Printf("WS: Client unregistered. Remaining: %d", len(b.clients))

		case message := <-b.broadcast:
			b.mu.RLock()
			for client := range b.clients {
				select {
				case client.send <- message:
				default:
					// If the client's buffer is full, drop the message and close connection
					// to avoid blocking the broadcaster.
					go func(c *Client) { b.unregister <- c }(client)
				}
			}
			b.mu.RUnlock()
		}
	}
}

// Broadcast sends a message to all connected clients.
func (b *Broadcaster) Broadcast(message []byte) {
	b.broadcast <- message
}

// StartClient handles the lifecycle of a single WebSocket connection.
func (b *Broadcaster) StartClient(conn *websocket.Conn) {
	client := &Client{conn: conn, send: make(chan []byte, 256)}
	b.register <- client

	// Write loop
	go func() {
		defer func() {
			b.unregister <- client
			client.conn.Close()
		}()
		for {
			message, ok := <-client.send
			if !ok {
				// The broadcaster closed the channel.
				return
			}
			if err := client.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				log.Printf("WS: Write error: %v", err)
				return
			}
		}
	}()

	// Read loop (used for heartbeats/client-to-server messages if needed)
	go func() {
		defer func() {
			b.unregister <- client
			client.conn.Close()
		}()
		for {
			_, _, err := client.conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					log.Printf("WS: Read error: %v", err)
				}
				break
			}
		}
	}()
}
