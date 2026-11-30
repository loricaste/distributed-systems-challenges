package main

import (
	"encoding/json"
	"log"
	"os"
	"sync"
	"sync/atomic"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

// broadcast scrive , gossip legge. queste sono le responsabilità
// i messaggi non hanno duplicati
// dove siamo rimasti:
// riga 47 la gestione dell' errore
// riga 47 l'errore deve andare a scrivere nei failed messages
// funzione retryFailed che recupera da failedmessages e rilancia
// usa ricorsione o qualcosa che non blocchi la scrittura su failed intanto
// implementare la funzione gossip che per ora è solo stub
func main() {

	counter := &atomic.Int64{}

	n := maelstrom.NewNode()

	storedMessages := map[int64]any{}

	failedMessages := map[int64]struct{}{}

	var mu sync.Mutex

	n.Handle("broadcast", func(msg maelstrom.Message) error {

		var body struct {
			Message int `json:"message"`
		}

		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		mu.Lock()
		storedMessages[counter.Add(1)] = body.Message
		mu.Unlock()

		for _, receivedCode := range n.NodeIDs() {
			if receivedCode == n.ID() {
				continue
			}
			n.Send(receivedCode, map[string]any{"type": "gossip", "message": body.Message})
		}

		return n.Reply(msg, map[string]any{
			"type": "broadcast_ok",
		})
	})

	n.Handle("read", func(msg maelstrom.Message) error {

		mu.Lock()
		receivedMessages := []any{}
		for _, value := range storedMessages {
			receivedMessages = append(receivedMessages, value)
		}
		mu.Unlock()

		body := map[string]any{
			"type":     "read_ok",
			"messages": receivedMessages,
		}

		return n.Reply(msg, body)
	})

	n.Handle("topology", func(msg maelstrom.Message) error {

		body := map[string]any{
			"type": "topology_ok",
		}

		return n.Reply(msg, body)
	})

	n.Handle("gossip", func(msg maelstrom.Message) error {

		nodes := n.NodeIDs()

		body := map[string]any{
			"type": "topology_ok",
		}

		return n.Reply(msg, body)
	})

	// func retryFailed() {
	// 	//

	// }

	// Execute the node's message loop. This will run until STDIN is closed.
	if err := n.Run(); err != nil {
		log.Printf("ERROR: %s", err)
		os.Exit(1)
	}
}
