package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
)

// One number per request on purpose: bulk lookups look like contact scraping to WhatsApp.
func registerOnWhatsApp(client *whatsmeow.Client) {
	http.HandleFunc("/api/on-whatsapp", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Phone string `json:"phone"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Phone is required", http.StatusBadRequest)
			return
		}
		phone := strings.TrimPrefix(strings.TrimSpace(req.Phone), "+")
		if phone == "" || strings.Trim(phone, "0123456789") != "" {
			http.Error(w, "Phone must be one number in international format", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() || !client.IsLoggedIn() {
			writeJSONResult(w, false, "Not connected to WhatsApp")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		found, err := client.IsOnWhatsApp(ctx, []string{"+" + phone})
		if err != nil || len(found) == 0 {
			writeJSONResult(w, false, fmt.Sprintf("Lookup failed: %v", err))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"success": true, "on_whatsapp": found[0].IsIn})
	})
}
