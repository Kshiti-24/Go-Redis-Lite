package protocol

type RESPValue struct {
	Type   byte
	Str    string
	Int    int64
	Array  []RESPValue
	IsNull bool
}