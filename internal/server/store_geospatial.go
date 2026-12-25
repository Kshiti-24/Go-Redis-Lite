package server

import (
	"fmt"
	"math"
	"strings"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func validateLatLong(longitude float64, latitude float64) string {
	longInvalid := math.IsNaN(longitude) || math.IsInf(longitude, 0) || longitude < constant.MINLONG || longitude > constant.MAXLONG
	latInvalid := math.IsNaN(latitude) || math.IsInf(latitude, 0) || latitude < constant.MINLAT || latitude > constant.MAXLAT

	switch {
	case longInvalid && latInvalid:
		return fmt.Sprintf("ERR invalid longitude,latitude pair %f,%f", longitude, latitude)
	case longInvalid:
		return fmt.Sprintf("ERR invalid longitude value %f", longitude)
	case latInvalid:
		return fmt.Sprintf("ERR invalid latitude value %f", latitude)
	default:
		return ""
	}
}

func (s *Store) Geoadd(key string, longitude float64, latitude float64, place string) (int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	calculatedScore := float64(encodeGeoscore(longitude, latitude))
	zs, exists := s.zsets[key]
	if !exists {
		zs = &ZSet{
			dict:  map[string]float64{place: calculatedScore},
			items: []zsetEntry{{member: place, score: calculatedScore}},
		}
		s.zsets[key] = zs
		return 1
	}

	if _, ok := zs.dict[place]; ok {
		zs.dict[place] = calculatedScore
		for i := range zs.items {
			if zs.items[i].member == place {
				zs.items[i].score = calculatedScore
				break
			}
		}
		return 0
	}

	zs.dict[place] = calculatedScore
	zs.items = append(zs.items, zsetEntry{member: place, score: calculatedScore})
	return 1
}

func encodeGeoscore(longitude float64, latitude float64) uint64 {
	normalizedLongitude := math.Pow(2, 26) * (longitude - constant.MINLONG) / constant.LONG_RANGE
	normalizedLatitude := math.Pow(2, 26) * (latitude - constant.MINLAT) / constant.LAT_RANGE

	lonInt := uint32(normalizedLongitude)
	latInt := uint32(normalizedLatitude)

	return interleave(latInt, lonInt)
}

func interleave(x, y uint32) uint64 {
	xSpread := spreadInt32ToInt64(x)
	ySpread := spreadInt32ToInt64(y)
	yShifted := ySpread << 1
	return xSpread | yShifted
}

func spreadInt32ToInt64(v uint32) uint64 {
	result := uint64(v) & 0x03FFFFFF
	result = (result | (result << 16)) & 0x0000FFFF0000FFFF
	result = (result | (result << 8)) & 0x00FF00FF00FF00FF
	result = (result | (result << 4)) & 0x0F0F0F0F0F0F0F0F
	result = (result | (result << 2)) & 0x3333333333333333
	result = (result | (result << 1)) & 0x5555555555555555
	return result
}

func (s *Store) Geopos(key string, places []string) []*Coordinates {
	s.mu.RLock()
	defer s.mu.RUnlock()

	resp := make([]*Coordinates, len(places))
	zs, exists := s.zsets[key]
	if !exists {
		return resp
	}

	for i, place := range places {
		score, ok := zs.dict[place]
		if !ok {
			continue
		}
		coords := decodeGeoscore(uint64(score))
		resp[i] = &coords
	}

	return resp
}

func decodeGeoscore(geoCode uint64) Coordinates {
	latBits := geoCode
	lonBits := geoCode >> 1

	gridLongitudeNumber := compactInt64ToInt32(lonBits)
	gridLatitudeNumber := compactInt64ToInt32(latBits)

	return convertGridNumbersToCoordinates(gridLongitudeNumber, gridLatitudeNumber)
}

func compactInt64ToInt32(v uint64) uint32 {
	result := v & 0x5555555555555555
	result = (result | (result >> 1)) & 0x3333333333333333
	result = (result | (result >> 2)) & 0x0F0F0F0F0F0F0F0F
	result = (result | (result >> 4)) & 0x00FF00FF00FF00FF
	result = (result | (result >> 8)) & 0x0000FFFF0000FFFF
	result = (result | (result >> 16)) & 0x00000000FFFFFFFF
	return uint32(result)
}

func convertGridNumbersToCoordinates(gridLongitudeNumber, gridLatitudeNumber uint32) Coordinates {
	scale := math.Pow(2, 26)
	lonMin := constant.MINLONG + constant.LONG_RANGE*(float64(gridLongitudeNumber)/scale)
	lonMax := constant.MINLONG + constant.LONG_RANGE*(float64(gridLongitudeNumber+1)/scale)
	latMin := constant.MINLAT + constant.LAT_RANGE*(float64(gridLatitudeNumber)/scale)
	latMax := constant.MINLAT + constant.LAT_RANGE*(float64(gridLatitudeNumber+1)/scale)

	return Coordinates{
		Longitude: (lonMin + lonMax) / 2,
		Latitude:  (latMin + latMax) / 2,
	}
}

func (s *Store) Geodist(key, member1, member2 string) (float64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	zs, exists := s.zsets[key]
	if !exists {
		return 0, false
	}

	score1, ok1 := zs.dict[member1]
	score2, ok2 := zs.dict[member2]
	if !ok1 || !ok2 {
		return 0, false
	}

	c1 := decodeGeoscore(uint64(score1))
	c2 := decodeGeoscore(uint64(score2))
	return haversineDistanceMeters(c1, c2), true
}

func haversine(val float64) float64 {
	return 0.5 * (1 - math.Cos(val))
}

func degToRad(deg float64) float64 {
	return deg * math.Pi / 180.0
}

func haversineDistanceMeters(a, b Coordinates) float64 {
	lat1 := degToRad(a.Latitude)
	lon1 := degToRad(a.Longitude)
	lat2 := degToRad(b.Latitude)
	lon2 := degToRad(b.Longitude)

	dLat := lat2 - lat1
	dLon := lon2 - lon1

	h := haversine(dLat) + math.Cos(lat1)*math.Cos(lat2)*haversine(dLon)
	if h > 1 {
		h = 1
	}
	return 2 * constant.EarthRadiusMeters * math.Asin(math.Sqrt(h))
}

func unitToMeters(unit string) (float64, bool) {
	switch strings.ToLower(unit) {
	case "m":
		return 1, true
	case "km":
		return 1000, true
	case "mi":
		return 1609.344, true
	case "ft":
		return 0.3048, true
	default:
		return 0, false
	}
}

func (s *Store) Geosearch(key string, centerLon float64, centerLat float64, radiusMeters float64) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	zs, exists := s.zsets[key]
	if !exists {
		return nil
	}

	center := Coordinates{Longitude: centerLon, Latitude: centerLat}
	var matches []string

	for _, entry := range zs.items {
		coords := decodeGeoscore(uint64(entry.score))
		if haversineDistanceMeters(center, coords) <= radiusMeters {
			matches = append(matches, entry.member)
		}
	}

	return matches
}