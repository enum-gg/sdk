package enum

import (
	"cmp"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ChartOptions change how a chart looks. The zero value is a medium, dark chart
// of the last 24 hours.
type ChartOptions struct {
	// Size is "small", "medium" or "large": 400, 600 or 800 wide.
	Size string
	// Background is "dark", "light", "transparent", or six hex digits such as
	// "1a2b3c".
	Background string
	// Color is the color of the bars, as six hex digits.
	Color string
	// Hours is 6, 12 or 24.
	Hours int
	// HideTitle takes away the line of text above the bars.
	HideTitle bool
	// Version is anything that changes. Discord keeps a picture for as long as
	// its address is the same, and this changes the address. Empty, it is the
	// current minute. Pass the id of an event to change it only when something
	// happened.
	Version string
}

// Chart is the address of a picture of the server's players over the last day,
// for a Discord embed or a web page. Enum hosts it and it needs no key. It stops
// working when the server leaves your project.
func (s Server) Chart(opts ChartOptions) string {
	address, err := url.Parse(s.ChartURL)
	if err != nil {
		return s.ChartURL
	}
	query := address.Query()
	set := func(name, value string) {
		if value != "" {
			query.Set(name, value)
		}
	}
	set("size", opts.Size)
	set("background", strings.TrimPrefix(opts.Background, "#"))
	set("color", strings.TrimPrefix(opts.Color, "#"))
	if opts.Hours != 0 {
		set("hours", strconv.Itoa(opts.Hours))
	}
	if opts.HideTitle {
		set("title", "off")
	}
	set("v", cmp.Or(opts.Version, strconv.FormatInt(time.Now().Unix()/60, 36)))
	address.RawQuery = query.Encode()
	return address.String()
}
