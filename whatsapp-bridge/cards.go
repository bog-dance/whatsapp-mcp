package main

import (
	"fmt"
	"strings"

	"go.mau.fi/whatsmeow/proto/waE2E"
)

// Contact cards and locations have no text of their own, so they would be dropped otherwise.
func extractCardText(m *waE2E.Message) string {
	if c := m.GetContactMessage(); c != nil {
		return "[contact] " + c.GetDisplayName() + " " + vcardPhones(c.GetVcard())
	}
	if arr := m.GetContactsArrayMessage(); arr != nil {
		var parts []string
		for _, c := range arr.GetContacts() {
			parts = append(parts, c.GetDisplayName()+" "+vcardPhones(c.GetVcard()))
		}
		return "[contacts] " + strings.Join(parts, "; ")
	}
	if l := m.GetLocationMessage(); l != nil {
		return strings.TrimSpace(fmt.Sprintf("[location] https://maps.google.com/?q=%f,%f %s %s",
			l.GetDegreesLatitude(), l.GetDegreesLongitude(), l.GetName(), l.GetAddress()))
	}
	if l := m.GetLiveLocationMessage(); l != nil {
		return fmt.Sprintf("[live location] https://maps.google.com/?q=%f,%f", l.GetDegreesLatitude(), l.GetDegreesLongitude())
	}
	return ""
}

func vcardPhones(vcard string) string {
	var phones []string
	for _, line := range strings.Split(vcard, "\n") {
		if i := strings.LastIndex(line, ":"); i > 0 && strings.Contains(strings.ToUpper(line[:i]), "TEL") {
			phones = append(phones, strings.TrimSpace(line[i+1:]))
		}
	}
	return strings.Join(phones, ", ")
}
