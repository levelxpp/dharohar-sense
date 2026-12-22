// Package sms sends text messages through a provider.
package sms

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Provider sends SMS.
type Provider interface {
	// Send delivers body to `to`. key identifies this logical message; providers that
	// support idempotency keys will not deliver the same key twice.
	Send(ctx context.Context, key, to, body string) (msgID string, err error)
	// Lookup reports whether a message with this key was already accepted.
	// ok=false with err=nil means "definitely not sent". Providers without lookup
	// return ErrNoLookup.
	Lookup(ctx context.Context, key string) (msgID string, ok bool, err error)
}

// ErrNoLookup is returned by providers that cannot tell whether a message was sent.
var ErrNoLookup = errors.New("provider cannot look up messages by key")

// Permanent marks errors that retrying will not fix (bad number, auth failure).
type Permanent struct{ Err error }

func (p Permanent) Error() string { return p.Err.Error() }
func (p Permanent) Unwrap() error { return p.Err }

var client = &http.Client{Timeout: 10 * time.Second}

// Mock talks to cmd/smsmock, a stand-in for a real gateway with an idempotency API.
type Mock struct{ BaseURL string }

func (m Mock) Send(ctx context.Context, key, to, body string) (string, error) {
	b, _ := json.Marshal(map[string]string{"to": to, "body": body})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, m.BaseURL+"/send", bytes.NewReader(b))
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		ID    string `json:"id"`
		Error string `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	switch {
	case resp.StatusCode == 200:
		return out.ID, nil
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return "", Permanent{fmt.Errorf("smsmock %d: %s", resp.StatusCode, out.Error)}
	default:
		return "", fmt.Errorf("smsmock %d: %s", resp.StatusCode, out.Error)
	}
}

func (m Mock) Lookup(ctx context.Context, key string) (string, bool, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, m.BaseURL+"/messages/"+url.PathEscape(key), nil)
	resp, err := client.Do(req)
	if err != nil {
		return "", false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		return "", false, nil
	}
	if resp.StatusCode != 200 {
		return "", false, fmt.Errorf("smsmock lookup %d", resp.StatusCode)
	}
	var out struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out.ID, true, nil
}

// Twilio sends real SMS. Twilio has no idempotency key, so Lookup is not available and
// the notifier must decide what to do after a crash between "send" and "record sent".
type Twilio struct {
	AccountSID, AuthToken, From string
}

func (t Twilio) Send(ctx context.Context, key, to, body string) (string, error) {
	form := url.Values{"To": {to}, "From": {t.From}, "Body": {body}}
	u := "https://api.twilio.com/2010-04-01/Accounts/" + t.AccountSID + "/Messages.json"
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(form.Encode()))
	req.SetBasicAuth(t.AccountSID, t.AuthToken)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out struct {
		SID     string `json:"sid"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(raw, &out)
	switch {
	case resp.StatusCode == 200 || resp.StatusCode == 201:
		return out.SID, nil
	case resp.StatusCode == 429 || resp.StatusCode >= 500:
		return "", fmt.Errorf("twilio %d: %s", resp.StatusCode, out.Message)
	default:
		return "", Permanent{fmt.Errorf("twilio %d: %s", resp.StatusCode, out.Message)}
	}
}

func (t Twilio) Lookup(context.Context, string) (string, bool, error) { return "", false, ErrNoLookup }

// Body renders the message text for an alert in the recipient's language.
func Body(lang, scope, to, place string, levelCM float64, reason string) string {
	switch scope {
	case "village":
		if to == "DANGER" {
			return fmt.Sprintf("DHAROHAR VILLAGE ALERT: %s is in DANGER. %s. Open the dashboard and start evacuation support.", place, reason)
		}
		return fmt.Sprintf("DHAROHAR: %s back to NORMAL. %s.", place, reason)
	case "sensor":
		return fmt.Sprintf("DHAROHAR FIELD: sensor %s is %s. %s.", place, to, reason)
	}
	cm := int(levelCM + 0.5)
	if to == "WARNING_EXPECTED" {
		switch lang {
		case "hi":
			return fmt.Sprintf("पूर्व-चेतावनी: अनुमान है कि अगले 30 मिनट में आपके घर के पास पानी 60 सेमी पार करेगा (अभी %d सेमी)। ज़रूरी सामान ऊपर रखें। - धरोहर", cm)
		case "as":
			return fmt.Sprintf("আগতীয়া সতৰ্কবাণী: অহা 30 মিনিটত আপোনাৰ ঘৰৰ ওচৰত পানী 60 ছে.মি. পাৰ হ'ব পাৰে (এতিয়া %d ছে.মি.)। প্ৰস্তুত থাকক। - ধৰোহৰ", cm)
		default:
			return fmt.Sprintf("EARLY WARNING: water near your house is forecast to pass 60 cm within 30 minutes (now %d cm). Move valuables up now. - Dharohar", cm)
		}
	}
	switch lang {
	case "hi":
		switch to {
		case "DANGER":
			return fmt.Sprintf("खतरा: आपके घर के पास पानी %d सेमी है। तुरंत ऊँची जगह जाएँ, बच्चों और बुज़ुर्गों को पहले ले जाएँ। - धरोहर", cm)
		case "WARNING":
			return fmt.Sprintf("चेतावनी: आपके घर के पास पानी %d सेमी है और बढ़ रहा है। ज़रूरी सामान ऊपर रखें, तैयार रहें। - धरोहर", cm)
		default:
			return "राहत: आपके घर के पास पानी कम हो गया है। सावधानी बरतते रहें। - धरोहर"
		}
	case "as":
		// Assamese text should be reviewed by a native speaker before field use.
		switch to {
		case "DANGER":
			return fmt.Sprintf("বিপদ: আপোনাৰ ঘৰৰ ওচৰত পানী %d ছে.মি.। লগে লগে ওখ ঠাইলৈ যাওক। - ধৰোহৰ", cm)
		case "WARNING":
			return fmt.Sprintf("সতৰ্কবাণী: আপোনাৰ ঘৰৰ ওচৰত পানী %d ছে.মি. আৰু বাঢ়িছে। প্ৰস্তুত থাকক। - ধৰোহৰ", cm)
		default:
			return "সকাহ: আপোনাৰ ঘৰৰ ওচৰত পানী কমিছে। সাৱধানে থাকক। - ধৰোহৰ"
		}
	default:
		switch to {
		case "DANGER":
			return fmt.Sprintf("DANGER: water near your house is %d cm. Move to high ground now; take children and elders first. - Dharohar", cm)
		case "WARNING":
			return fmt.Sprintf("WARNING: water near your house is %d cm and rising. Move valuables up and be ready to leave. - Dharohar", cm)
		default:
			return "ALL CLEAR: water near your house has gone down. Stay careful. - Dharohar"
		}
	}
}
