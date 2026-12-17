package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

type MarkReadRequest struct {
	Recipient string `json:"recipient"`
	// Unix seconds; messages after it stay unread. 0 means everything stored so far
	UpTo int64 `json:"up_to"`
}

type unreadBatch struct {
	chat, sender types.JID
	ids          []types.MessageID
}

// A contact's messages can be stored under the phone number JID, the LID, or both.
func chatAliases(ctx context.Context, client *whatsmeow.Client, jid types.JID) []types.JID {
	aliases := []types.JID{jid}
	switch jid.Server {
	case types.DefaultUserServer:
		if lid, err := client.Store.LIDs.GetLIDForPN(ctx, jid); err == nil && !lid.IsEmpty() {
			aliases = append(aliases, lid)
		}
	case types.HiddenUserServer:
		if pn, err := client.Store.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
			aliases = append(aliases, pn)
		}
	}
	return aliases
}

// Receipts go per sender, so incoming messages of a group are split by who wrote them.
func (store *MessageStore) incomingBatches(chat types.JID, upTo time.Time) ([]*unreadBatch, error) {
	rows, err := store.db.Query(
		`SELECT id, COALESCE(sender_jid, ''), COALESCE(sender, '') FROM messages
		 WHERE chat_jid = ? AND is_from_me = 0 AND timestamp <= ? ORDER BY timestamp DESC LIMIT 100`,
		chat.String(), upTo)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	bySender := map[string]*unreadBatch{}
	var batches []*unreadBatch
	for rows.Next() {
		var id, senderJID, sender string
		if err := rows.Scan(&id, &senderJID, &sender); err != nil {
			return nil, err
		}
		from := types.EmptyJID
		if chat.Server == types.GroupServer {
			if senderJID == "" {
				senderJID = sender
			}
			if !strings.Contains(senderJID, "@") {
				continue
			}
			if from, err = types.ParseJID(senderJID); err != nil {
				continue
			}
			from = from.ToNonAD()
		}
		batch := bySender[from.String()]
		if batch == nil {
			batch = &unreadBatch{chat: chat, sender: from}
			bySender[from.String()] = batch
			batches = append(batches, batch)
		}
		batch.ids = append(batch.ids, id)
	}
	return batches, rows.Err()
}

func registerMarkRead(client *whatsmeow.Client, messageStore *MessageStore) {
	http.HandleFunc("/api/mark-read", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req MarkReadRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Recipient == "" {
			http.Error(w, "Recipient is required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			writeJSONResult(w, false, "Not connected to WhatsApp")
			return
		}
		jid, err := resolveRecipientJID(req.Recipient)
		if err != nil {
			writeJSONResult(w, false, fmt.Sprintf("Error parsing JID: %v", err))
			return
		}
		upTo := time.Now()
		if req.UpTo > 0 {
			upTo = time.Unix(req.UpTo, 999999999)
		}

		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		total := 0
		for _, chat := range chatAliases(ctx, client, jid) {
			batches, err := messageStore.incomingBatches(chat, upTo)
			if err != nil {
				writeJSONResult(w, false, fmt.Sprintf("Failed to read messages: %v", err))
				return
			}
			for _, b := range batches {
				if err := client.MarkRead(ctx, b.ids, time.Now(), b.chat, b.sender); err != nil {
					writeJSONResult(w, false, fmt.Sprintf("Failed to mark as read: %v", err))
					return
				}
				total += len(b.ids)
			}
		}
		msg := fmt.Sprintf("Marked %d messages as read in %s", total, jid)
		fmt.Println(msg)
		writeJSONResult(w, true, msg)
	})
}
