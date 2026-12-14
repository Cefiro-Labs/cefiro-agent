package rgwadmin

// AllCodes lists every code of the Refusals table, for the tests that walk it.
func AllCodes() []Code {
	out := make([]Code, 0, len(codes))
	for c := range codes {
		out = append(out, c)
	}
	return out
}
