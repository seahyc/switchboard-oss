package accounts

import (
	"testing"
)

func TestParse(t *testing.T) {
	good := `{"accounts":[
	 {"id":"gmail:Bot@Example.com","platform":"gmail","owner":false,"credentials_file":"/p/g.json"},
	 {"id":"gmail:me@work.example","platform":"gmail","keyring":true},
	 {"id":"gdrive:bot@example.com","platform":"gdrive","owner":false,"credentials_file":"/p/g.json","files":["f1"]},
	 {"id":"lark:me","platform":"lark","config_dir":"/p/lark/"},
	 {"id":"lark:bot","platform":"lark","kind":"bot","config_dir":"/p/lark"}]}`
	accs, err := Parse([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	if accs[0].ID != "gmail:bot@example.com" || accs[0].IsOwner() || !accs[1].IsOwner() || accs[4].IsOwner() {
		t.Fatalf("accounts = %+v", accs)
	}
	if accs[3].ConfigDir != "/p/lark" || accs[3].Kind != KindUser {
		t.Fatalf("lark = %+v", accs[3])
	}
	if got := accs[0].StatePath("/s"); got != "/s/gmail-bot@example.com.json" {
		t.Fatalf("state = %s", got)
	}
	mail, err := Parse([]byte(`{"accounts":[{"id":"larkmail:Me@Work.example","platform":"larkmail","config_dir":"/p/lark/","folders":["INBOX"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if m := mail[0]; m.ID != "larkmail:me@work.example" || m.ConfigDir != "/p/lark" || !m.IsOwner() ||
		m.StatePath("/s") != "/s/larkmail-me@work.example.json" {
		t.Fatalf("larkmail = %+v", m)
	}
	for name, bad := range map[string]string{
		"telegram creds":   `{"accounts":[{"id":"telegram:2","platform":"telegram","credentials_file":"/x"}]}`,
		"whatsapp id":      `{"accounts":[{"id":"wa:2","platform":"whatsapp"}]}`,
		"relative session": `{"accounts":[{"id":"whatsapp:2","platform":"whatsapp","state_file":"wa.db"}]}`,
		"telegram bot":     `{"accounts":[{"id":"telegram:2","platform":"telegram","kind":"bot"}]}`,
		"larkmail id":      `{"accounts":[{"id":"larkmail:me","platform":"larkmail","config_dir":"/a"}]}`,
		"larkmail no dir":  `{"accounts":[{"id":"larkmail:a@b","platform":"larkmail"}]}`,
		"larkmail creds":   `{"accounts":[{"id":"larkmail:a@b","platform":"larkmail","config_dir":"/a","credentials_file":"/x"}]}`,
		"larkmail bot":     `{"accounts":[{"id":"larkmail:a@b","platform":"larkmail","kind":"bot","config_dir":"/a"}]}`,
		"folders on gmail": `{"accounts":[{"id":"gmail:a@b","platform":"gmail","keyring":true,"folders":["INBOX"]}]}`,
		"folders on lark":  `{"accounts":[{"id":"lark:a","platform":"lark","config_dir":"/a","folders":["INBOX"]}]}`,
		"dup":              `{"accounts":[{"id":"lark:a","platform":"lark","config_dir":"/a"},{"id":"lark:a","platform":"lark","config_dir":"/b"}]}`,
		"gmail id":         `{"accounts":[{"id":"gmail:nobody","platform":"gmail","credentials_file":"/x"}]}`,
		"no creds":         `{"accounts":[{"id":"gmail:a@b","platform":"gmail"}]}`,
		"both creds":       `{"accounts":[{"id":"gmail:a@b","platform":"gmail","keyring":true,"credentials_file":"/x"}]}`,
		"drive keyring":    `{"accounts":[{"id":"gdrive:a@b","platform":"gdrive","keyring":true}]}`,
		"relative lark":    `{"accounts":[{"id":"lark:a","platform":"lark","config_dir":"lark"}]}`,
		"two lark users":   `{"accounts":[{"id":"lark:a","platform":"lark","config_dir":"/a"},{"id":"lark:b","platform":"lark","config_dir":"/a"}]}`,
		"gmail bot":        `{"accounts":[{"id":"gmail:a@b","platform":"gmail","kind":"bot","credentials_file":"/x"}]}`,
		"unknown field":    `{"accounts":[{"id":"lark:a","platform":"lark","config_dir":"/a","token":"x"}]}`,
		"unknown kind":     `{"accounts":[{"id":"lark:a","platform":"lark","kind":"robot","config_dir":"/a"}]}`,
		"slash in id":      `{"accounts":[{"id":"lark:a/b","platform":"lark","config_dir":"/a"}]}`,
		"unknown platform": `{"accounts":[{"id":"x:a","platform":"slack"}]}`,
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestParseTelegramAndWhatsApp(t *testing.T) {
	accs, err := Parse([]byte(`{"accounts":[
	 {"id":"telegram:work","platform":"telegram"},
	 {"id":"whatsapp:work","platform":"whatsapp","state_file":"/p/wa-work.db"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := accs[0].StatePath("/s"); got != "/s/telegram-work.session" {
		t.Fatalf("telegram session = %s", got)
	}
	if got := accs[1].StatePath("/s"); got != "/p/wa-work.db" {
		t.Fatalf("whatsapp session = %s", got)
	}
	if !accs[0].IsOwner() || accs[0].Kind != KindUser {
		t.Fatalf("telegram = %+v", accs[0])
	}
}
