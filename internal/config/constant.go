package config

import (
	"errors"
)

const (
	SimpleStringType byte = '+'
	ErrorType        byte = '-'
	IntegerType      byte = ':'
	BulkStringType   byte = '$'
	ArrayType        byte = '*'
)

const (
	Replication string = "replication"
	Default string = "default"
)

const (
	DIR string = "DIR"
	DBFILENAME string = "DBFILENAME"
	REDIS0011 string = "REDIS0011"
	APPENDONLY string = "APPENDONLY"
	APPENDDIRNAME string = "APPENDDIRNAME"
	APPENDFILENAME string = "APPENDFILENAME"
	APPENDFSYNC string = "APPENDFSYNC"
)

var ErrIncomplete = errors.New("incomplete RESP frame")

var CRLFBytes = []byte("\r\n")
var CRLFString = "\r\n"

const (
	AND string = "AND"
	OR string = "OR"
)

const (
	MINLONG float64 = -180
	MAXLONG float64 = 180
	MINLAT float64 = -85.05112878
	MAXLAT float64 = 85.05112878
	LAT_RANGE = MAXLAT - MINLAT
	LONG_RANGE = MAXLONG - MINLONG
 	EarthRadiusMeters float64 = 6372797.560856
)