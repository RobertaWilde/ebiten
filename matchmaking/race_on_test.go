//go:build race

package matchmaking

// raceDetectorEnabled reports whether the test binary was built with the
// race detector. Timing gates are meaningless under race instrumentation.
const raceDetectorEnabled = true
