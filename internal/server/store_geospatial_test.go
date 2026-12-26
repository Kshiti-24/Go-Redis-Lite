package server

import (
	"math"
	"sync"
	"testing"
)

func TestStoreGeospatialValidationEncodeDecodeAndQueries(t *testing.T) {
	if validateLatLong(200, 0) == "" {
		t.Fatalf("expected invalid longitude error")
	}
	if validateLatLong(0, 100) == "" {
		t.Fatalf("expected invalid latitude error")
	}
	if validateLatLong(200, 100) == "" {
		t.Fatalf("expected invalid pair error")
	}
	if validateLatLong(math.NaN(), 26.8) == "" {
		t.Fatalf("expected NaN error")
	}
	if validateLatLong(80.9462, 26.8467) != "" {
		t.Fatalf("expected valid Lucknow coordinates")
	}

	s := NewStore()
	if added := s.Geoadd("cities", 80.9462, 26.8467, "Lucknow"); added != 1 {
		t.Fatalf("expected added=1, got %d", added)
	}
	// Updating existing place returns 0.
	if added := s.Geoadd("cities", 80.9462, 26.8467, "Lucknow"); added != 0 {
		t.Fatalf("expected added=0 on update, got %d", added)
	}
	if added := s.Geoadd("cities", 77.2090, 28.6139, "Delhi"); added != 1 {
		t.Fatalf("expected added=1 for Delhi, got %d", added)
	}

	pos := s.Geopos("cities", []string{"Lucknow", "Missing", "Delhi"})
	if len(pos) != 3 || pos[0] == nil || pos[1] != nil || pos[2] == nil {
		t.Fatalf("unexpected Geopos results: %+v", pos)
	}
	if math.Abs(pos[0].Longitude-80.9462) > 0.01 || math.Abs(pos[0].Latitude-26.8467) > 0.01 {
		t.Fatalf("Lucknow decoded coords drifted too far: %+v", *pos[0])
	}

	dist, ok := s.Geodist("cities", "Lucknow", "Delhi")
	if !ok || dist < 350_000 || dist > 500_000 {
		t.Fatalf("unexpected Lucknow-Delhi distance: dist=%f ok=%v", dist, ok)
	}
	if _, ok := s.Geodist("cities", "Lucknow", "Missing"); ok {
		t.Fatalf("expected false for missing member")
	}

	matches := s.Geosearch("cities", 80.9462, 26.8467, 50_000)
	if len(matches) != 1 || matches[0] != "Lucknow" {
		t.Fatalf("expected only Lucknow within 50km, got %v", matches)
	}

	if meters, ok := unitToMeters("km"); !ok || meters != 1000 {
		t.Fatalf("unexpected km conversion: %f ok=%v", meters, ok)
	}
	if _, ok := unitToMeters("invalid"); ok {
		t.Fatalf("expected false for invalid unit")
	}
}

func TestStoreGeospatialConcurrentRace(t *testing.T) {
	s := NewStore()
	const workers = 8
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			place := "p" + string(rune('0'+(id%4)))
			for i := range 100 {
				lon := 77.0 + float64((id+i)%10)*0.4
				lat := 25.0 + float64((id+i)%6)*0.5
				_ = s.Geoadd("race:geo", lon, lat, place)
				_ = s.Geopos("race:geo", []string{place})
				_, _ = s.Geodist("race:geo", "p0", place)
				_ = s.Geosearch("race:geo", 80.0, 26.5, 600_000)
			}
		}(w)
	}
	wg.Wait()
}
