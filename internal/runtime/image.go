package runtime

import (
	"fmt"
	"regexp"
)

const maxImage = 512

// imageRef is what docker takes for the name of an image: an optional registry,
// a path, an optional tag and an optional digest. It cannot start with a hyphen.
var imageRef = regexp.MustCompile(`^(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)*(?::[0-9]+)?/)?` +
	`[a-z0-9]+(?:(?:\.|_|__|-+)[a-z0-9]+)*(?:/[a-z0-9]+(?:(?:\.|_|__|-+)[a-z0-9]+)*)*` +
	`(?::\w[\w.-]{0,127})?(?:@[a-z][a-z0-9]*(?:[+._-][a-z][a-z0-9]*)*:[0-9a-fA-F]{32,})?$`)

// shownImage is an image's name fit to print, whatever it holds.
func shownImage(image string) string {
	if len(image) > 100 {
		image = image[:100] + "..."
	}
	// Quoting escapes what could steer a terminal.
	return fmt.Sprintf("%q", image)
}

// CheckImage refuses what is not the name of an image, so that docker cannot take
// it for one of its flags.
func CheckImage(image string) error {
	if len(image) > maxImage || !imageRef.MatchString(image) {
		return fmt.Errorf("%s is not a valid image name", shownImage(image))
	}
	return nil
}

// TrustImage says whether a container may be made from the image a snapshot
// records. A rented host can write snapshots, so it has to be one the user
// named: the configured one, or the one given with --image ("" for none).
func TrustImage(recorded, configured, given string) error {
	if err := CheckImage(recorded); err != nil {
		return fmt.Errorf("the snapshot's image: %w", err)
	}
	if recorded == configured || recorded == given {
		return nil
	}
	return fmt.Errorf("the snapshot was made from image %s, not from the configured %s; "+
		"if you made the session from it, pass it with --image", shownImage(recorded), shownImage(configured))
}
