package move

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"satchel/internal/compat"
	"satchel/internal/compute"
)

const (
	// maxOffers is how many offers are tried when the one before has gone.
	maxOffers = 5
	// createWait is for a create that is under way when the move is called off:
	// hearing its answer is how the machine is known.
	createWait = cleanupWait
)

// offers returns the machines that the session can run on, cheapest first.
func (m *Mover) offers(ctx context.Context, q compute.Need, facts compat.Facts) ([]compute.Offer, error) {
	q.MinComputeCap, q.MaxComputeCap = compat.CapRange(facts.TorchArchs)
	if q.MinCUDA == 0 {
		q.MinCUDA = facts.ImageCUDA
	}
	m.say("Searching Vast.ai for a machine...")
	found, err := m.Provider.Search(ctx, q)
	if err != nil {
		return nil, err
	}
	// Vast can only be asked for a range; which architectures the session's
	// PyTorch has within it is checked here.
	found = slices.DeleteFunc(found, func(o compute.Offer) bool {
		return compat.CheckGPU(facts, o.ComputeCap, o.CUDAMax) != nil
	})
	if len(found) == 0 {
		return nil, fmt.Errorf("no machine on offer fits these limits: %s", limits(q))
	}
	return found, nil
}

// limits names what a search was held to.
func limits(q compute.Need) string {
	set := []string{cmp.Or(q.GPUName, "any GPU model"), fmt.Sprintf("%d GPU(s)", max(q.NumGPUs, 1))}
	add := func(is bool, format string, value any) {
		if is {
			set = append(set, fmt.Sprintf(format, value))
		}
	}
	add(q.MaxDPH > 0, "at most $%.2f/hr", q.MaxDPH)
	add(q.MinCUDA > 0, "CUDA %.1f or later", q.MinCUDA)
	switch {
	case q.MinComputeCap > 0 && q.MaxComputeCap > 0:
		set = append(set, fmt.Sprintf("compute capability %d to %d", q.MinComputeCap, q.MaxComputeCap))
	default:
		add(q.MinComputeCap > 0, "compute capability %d or newer", q.MinComputeCap)
		add(q.MaxComputeCap > 0, "compute capability %d or older", q.MaxComputeCap)
	}
	add(q.DiskGB > 0, "%d GB of disk", q.DiskGB)
	return strings.Join(set, ", ")
}

// newLabel names one move's machine, so that it can be told from any other.
func newLabel(name string) (string, error) {
	var id [4]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("label the machine: %w", err)
	}
	return containerName(name) + "-" + hex.EncodeToString(id[:]), nil
}

func price(perGB float64, size int64) string {
	switch {
	case perGB < 0:
		return "an unknown price"
	case size < 0:
		return fmt.Sprintf("$%.3f/GB", perGB)
	}
	return fmt.Sprintf("$%.3f/GB (about $%.2f for this snapshot)", perGB, perGB*float64(size)/1e9)
}

// announce says what renting o costs. Vast bills traffic on top of the hours.
func (m *Mover) announce(o compute.Offer, diskGB int, size int64) {
	m.say("Renting %dx %s: $%.3f/hr including %d GB of disk.", o.NumGPUs, o.GPUName, o.DPH, diskGB)
	held := "of unknown size"
	if size >= 0 {
		held = fmt.Sprintf("%.1f GB", float64(size)/1e9)
	}
	m.say("Traffic is billed on top: down %s, up %s. The snapshot is %s; the image is extra.",
		price(o.DownPerGB, size), price(o.UpPerGB, size), held)
}

// rentFirst takes the first of offers that is still there. What it rented, or may
// have, is noted in v for the rollback.
func (m *Mover) rentFirst(ctx context.Context, v *toVast, offers []compute.Offer, r compute.Machine, size int64) error {
	var gone []error
	for _, o := range offers[:min(len(offers), maxOffers)] {
		if err := ctx.Err(); err != nil {
			return err
		}
		m.announce(o, r.DiskGB, size)
		creating, cancel := context.WithTimeout(context.WithoutCancel(ctx), createWait)
		id, err := m.Provider.Create(creating, o.ID, r)
		cancel()
		switch {
		case err == nil:
			v.instance, v.offer = id, o
			m.say("Rented instance %s; it is billing from now.", id)
			if err := m.Starts.SetHolder(v.name, v.label, v.holder()); err != nil {
				return err
			}
			return ctx.Err()
		// Before all else: a machine may be billing, whatever the reason was.
		case errors.Is(err, compute.ErrCreateUnclear):
			v.unclear = true
			return err
		case errors.Is(err, compute.ErrOfferGone):
			m.say("That offer has gone.")
			gone = append(gone, err)
		default:
			return err
		}
	}
	return fmt.Errorf("every offer tried has gone: %w", errors.Join(gone...))
}
