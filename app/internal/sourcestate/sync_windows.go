package sourcestate

// Windows does not provide the directory sync operation used on Unix here.
func syncDirectory(string) error { return nil }
