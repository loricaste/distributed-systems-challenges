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
// stiamo facendo la funzione retry failed che chiama send verso gossip
// la logica riga 113 - 116 è sbagliata.
// adesso in caso di errore mette false invece è l'opposto
// oppure posso fare proprio un delete però devo comunque invertire con
// se va tutto bene allora false / tolgo e in caso di errore true / lascio
func main() {

	counter := &atomic.Int64{}

	n := maelstrom.NewNode()

	// {1:1000 , 2 : 1001 , 3 : 1012}
	storedMessages := map[int64]any{}

	//{1: true,	3: true,	7: true, 	4: true,}
	failedMessages := map[int64]bool{}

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

		for _, topologyNode := range n.NodeIDs() {
			if topologyNode == n.ID() {
				continue
			}
			if err :=
				n.Send(topologyNode, map[string]any{
					"type": "gossip", "message": body.Message}); err != nil {
				mu.Lock()
				failedMessages[int64(body.Message)] = true
				mu.Unlock()
			}


		}

		// ritentare tutti i falliti con retryFailed
			// se retryFailed cicla su tutti i falliti 
			// questa rete di sicurezza tiene perchè 
			// finchè c'è almeno un valore inviato arriva in fondo 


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






	remainingFaileds := func() []int64 {

		// blocco 
		// copio remaining faileds 
		// tengo solo i valori da ritentare
		// sblocco 
		// restituisco i failed  
		mu.Lock()
		defer mu.Unlock()
		
		currentlyRemainingFaileds := make( []int64 , 0 , len(failedMessages) )
		for message , failedStatus := range failedMessages {
			if failedStatus {
				currentlyRemainingFaileds = append(currentlyRemainingFaileds , message)
			}
		}
		
		return currentlyRemainingFaileds
	}
	

	addToFaileds := func() {

		// blocco 
		// aggiungo un elemento a failedmessages
		// sblocco 

	}

	retryFailed := func() {

		// definisco correctlySentMessages in cui 
		correctlySentMessages := []any{}

		// metto i messaggi che sono stati consegnati 
		// correttamente a tutti i nodi 
		


		// copio failedMessages con remainingFaileds 
		actualFailedMessages := remainingFaileds() 
		// per ogni elemento di remainingFaileds
			// e per ogni nodo che non sono io 
				// invio 
				// se c'è un errore break
			// segno il messaggio in correctlySentMessages
		
		// blocco failedMessages
		// aggiorno in failedmessages segnando tutti 
		// i messsaggi che sono stati correttamente inviati 
		// sblocco failed messages 

		// prendo i mancanti con remainingFaileds 
		// se ne rimangono ancora 
			// riprovo retryFailed

		mu.Lock()
		for failedMessage, failed := range failedMessages {
			for _, topologyNode := range n.NodeIDs() {
				if topologyNode == n.ID() {
					continue
				}
				if err :=
					n.Send(topologyNode, map[string]any{
						"type": "gossip", "message": failedMessage}); err == nil {
					failedMessages[failedMessage] = false
				}
			}
		}
		mu.Unlock()

	}

	// Execute the node's message loop. This will run until STDIN is closed.
	if err := n.Run(); err != nil {
		log.Printf("ERROR: %s", err)
		os.Exit(1)
	}
}
