package registry

import (
	"fmt"
	"strings"

	"github.com/Pratanu123/notification-engine/internal/config"
	"github.com/Pratanu123/notification-engine/internal/model"
	"github.com/Pratanu123/notification-engine/internal/vendors"
	"github.com/Pratanu123/notification-engine/internal/vendors/email"
	"github.com/Pratanu123/notification-engine/internal/vendors/sms"
	"github.com/Pratanu123/notification-engine/internal/vendors/whatsapp"
)

// Registry maps channel names to their ordered vendor lists.
type Registry struct {
	byChannel map[string][]vendors.Vendor
}

func New(cfg config.Config) *Registry {
	return &Registry{
		byChannel: map[string][]vendors.Vendor{
			model.ChannelSMS: {
				sms.NewMockSmsVendorA(cfg.SMSVendorA),
				sms.NewMockSmsVendorB(cfg.SMSVendorB),
			},
			model.ChannelWhatsApp: {
				whatsapp.NewMockWaVendorA(cfg.WhatsAppVendorA),
				whatsapp.NewMockWaVendorB(cfg.WhatsAppVendorB),
			},
			model.ChannelEmail: {
				email.NewMockEmailVendorA(cfg.EmailVendorA),
				email.NewMockEmailVendorB(cfg.EmailVendorB),
			},
		},
	}
}

func (r *Registry) VendorsFor(channel string) ([]vendors.Vendor, error) {
	ch := strings.ToLower(strings.TrimSpace(channel))
	vendors, ok := r.byChannel[ch]
	if !ok || len(vendors) == 0 {
		return nil, fmt.Errorf("unsupported channel %q", channel)
	}
	return vendors, nil
}

func (r *Registry) SupportedChannels() []string {
	return []string{model.ChannelSMS, model.ChannelWhatsApp, model.ChannelEmail}
}

// NewTest builds a registry from an explicit channel→vendors map (tests).
func NewTest(byChannel map[string][]vendors.Vendor) *Registry {
	return &Registry{byChannel: byChannel}
}
