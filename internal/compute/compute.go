// Package compute is what satchel needs of a service that rents machines out. It
// calls no such service: each has a package of its own that implements Provider. Some
// things here still belong to one service: holders start with "vast:", IDs are
// numbers, and a machine gets its network key as TS_AUTHKEY.
package compute

import (
	"context"
	"errors"
	"strconv"
	"strings"
)

var (
	// ErrOfferGone means nothing was rented and another offer may work.
	ErrOfferGone = errors.New("the offer is gone")
	// ErrCreateUnclear means a machine may be running and billing: the caller
	// must look for the label.
	ErrCreateUnclear = errors.New("a machine may or may not have been rented")
	// ErrNoInstance means the instance no longer exists.
	ErrNoInstance = errors.New("no such instance")
	// ErrAuth means the service did not accept the API key.
	ErrAuth = errors.New("the API key was not accepted")
)

// LabelPrefix starts the label of every machine that satchel rents.
const LabelPrefix = "satchel-"

// Provider rents machines. It spends the user's money, so it offers datacenter
// machines only. Its errors never hold a key.
type Provider interface {
	// Search returns the offers that fit, cheapest first.
	Search(ctx context.Context, need Need) ([]Offer, error)
	// Create rents the offer with this ID and returns the ID of the instance. It
	// never tries twice. Any error but ErrCreateUnclear means that nothing was
	// rented.
	Create(ctx context.Context, offerID string, m Machine) (string, error)
	// Get returns ErrNoInstance only if the service has said that the instance is
	// gone, never because it could not be asked.
	Get(ctx context.Context, id string) (Instance, error)
	// List returns every instance on the account, or an error: a partial list could
	// hide a machine that is billing.
	List(ctx context.Context) ([]Instance, error)
	// Destroy returns nil only once the instance is known to be gone. One that was
	// already gone is not an error.
	Destroy(ctx context.Context, id string) error
}

// Need says which offers are wanted. A zero field means no such limit, except
// NumGPUs, where 0 means 1, and DiskGB, which must be positive.
type Need struct {
	GPUName                              string
	NumGPUs                              int
	MaxDPH                               float64
	MinCUDA                              float64
	DiskGB, MinComputeCap, MaxComputeCap int
}

// Offer is a machine that can be rented. DPH is dollars per hour.
type Offer struct {
	ID         string
	GPUName    string
	NumGPUs    int
	DPH        float64
	Datacenter bool
	CUDAMax    float64
	ComputeCap int
	// DownPerGB and UpPerGB are dollars per GB moved, -1 if unknown. They are not
	// part of DPH.
	DownPerGB, UpPerGB float64
}

// Machine describes the instance to rent. Script runs when it starts.
type Machine struct {
	Image         string
	DiskGB        int
	Label, Script string
	Env           map[string]string
}

// Instance is a rented machine.
type Instance struct {
	ID     string
	Label  string
	Status string // in the service's own words
	Dead   bool   // it will not run, or not again
	DPH    float64
}

// holderPrefix starts the name of a rented machine in leases and records.
const holderPrefix = "vast:"

// Holder is how a lease names the instance.
func Holder(id string) string { return holderPrefix + id }

// InstanceOf returns the ID of the instance that a lease names, and false if holder is
// no rented machine. The ID is a number, which is read as one: a rented host can
// have written it.
func InstanceOf(holder string) (id string, rented bool, err error) {
	id, rented = strings.CutPrefix(holder, holderPrefix)
	if !rented {
		return "", false, nil
	}
	id, err = Number(id)
	return id, true, err
}

// Number returns the usual form of an ID that is a number.
func Number(id string) (string, error) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil {
		return "", err
	}
	return strconv.FormatInt(n, 10), nil
}
