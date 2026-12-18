package main

// yobi webhook (18.12.2026): every live incoming message goes to the local yobi daemon on the Mac
// (POST 127.0.0.1:8790/event/whatsapp, Bearer token from ~/.config/yobi/token). No token file - nothing is sent,
// so the jkt server copy stays silent. Filtering (DMs, group mentions, no status/broadcast) happens in yobi.

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types/events"
)

var yobiHTTP = &http.Client{Timeout: 5 * time.Second}

func yobiToken() string {
	home, _ := os.UserHomeDir()
	b, err := os.ReadFile(filepath.Join(home, ".config", "yobi", "token"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func contextInfoOf(m *waProto.Message) *waProto.ContextInfo {
	switch {
	case m == nil:
		return nil
	case m.GetExtendedTextMessage() != nil:
		return m.GetExtendedTextMessage().GetContextInfo()
	case m.GetImageMessage() != nil:
		return m.GetImageMessage().GetContextInfo()
	case m.GetVideoMessage() != nil:
		return m.GetVideoMessage().GetContextInfo()
	case m.GetAudioMessage() != nil:
		return m.GetAudioMessage().GetContextInfo()
	case m.GetDocumentMessage() != nil:
		return m.GetDocumentMessage().GetContextInfo()
	case m.GetStickerMessage() != nil:
		return m.GetStickerMessage().GetContextInfo()
	}
	return nil
}

func notifyYobi(client *whatsmeow.Client, msg *events.Message, chatName, text, mediaType string) {
	token := yobiToken()
	if token == "" {
		return
	}
	var me []string
	if client.Store.ID != nil {
		me = append(me, client.Store.ID.ToNonAD().String())
	}
	if !client.Store.LID.IsEmpty() {
		me = append(me, client.Store.LID.ToNonAD().String())
	}
	ci := contextInfoOf(msg.Message)
	payload := map[string]any{
		"id":                 msg.Info.ID,
		"chat_jid":           msg.Info.Chat.String(),
		"chat_name":          chatName,
		"sender_jid":         msg.Info.Sender.String(),
		"sender_name":        msg.Info.PushName,
		"from_me":            msg.Info.IsFromMe,
		"is_group":           msg.Info.IsGroup,
		"ts":                 msg.Info.Timestamp.Unix(),
		"text":               text,
		"media_type":         mediaType,
		"mentions":           ci.GetMentionedJID(),
		"quoted_participant": ci.GetParticipant(),
		"me":                 me,
	}
	body, _ := json.Marshal(payload)
	url := os.Getenv("YOBI_URL")
	if url == "" {
		url = "http://127.0.0.1:8790"
	}
	req, err := http.NewRequest("POST", url+"/event/whatsapp", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := yobiHTTP.Do(req)
	if err != nil {
		return
	}
	resp.Body.Close()
}
