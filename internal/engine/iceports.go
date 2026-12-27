package engine

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/pion/webrtc/v4"
)

// ai-generated: the whole file (net.ice_udp_ports).

const (
	// lowestICEPort: the ports below it belong to services.
	lowestICEPort = 1024
	// leastICEPorts is the narrowest range. A join takes a port for every
	// address and reflexive server, and a rejoin takes new ones while the old
	// call still holds its own: in a range that is too narrow ICE gathers
	// nothing and the join fails without a word about the ports.
	leastICEPorts = 100
)

// ErrICEUDPPorts: net.ice_udp_ports is not a range ICE can take its ports from.
var ErrICEUDPPorts = errors.New("net.ice_udp_ports must be a range LOW-HIGH of at least 100 ports from 1024 to 65535")

// PortRange is a range of local ports, both ends in it. The zero value is no
// range: any free port.
type PortRange struct {
	Low, High uint16
}

// ParseICEUDPPorts reads net.ice_udp_ports: empty is no range.
func ParseICEUDPPorts(value string) (PortRange, error) {
	if value == "" {
		return PortRange{}, nil
	}
	refused := fmt.Errorf("%w: %q", ErrICEUDPPorts, value)
	first, last, isRange := strings.Cut(value, "-")
	if !isRange {
		return PortRange{}, refused
	}
	low, lowErr := strconv.ParseUint(first, 10, 16)
	high, highErr := strconv.ParseUint(last, 10, 16)
	if lowErr != nil || highErr != nil || low < lowestICEPort || high < low+leastICEPorts-1 {
		return PortRange{}, refused
	}
	return PortRange{Low: uint16(low), High: uint16(high)}, nil
}

// applyUDPPorts has ICE take the ports of its host and server reflexive
// candidates from ports; the socket of a relay candidate, which only dials out,
// takes any. ParseICEUDPPorts has refused what pion would, so a failure here is
// a programmer error.
func applyUDPPorts(settings *webrtc.SettingEngine, ports PortRange) {
	if ports == (PortRange{}) {
		return
	}
	if err := settings.SetEphemeralUDPPortRange(ports.Low, ports.High); err != nil {
		panic(err)
	}
}
