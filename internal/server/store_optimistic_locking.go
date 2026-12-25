package server

func (h *Handler) validateWatchedKeys(tx *txSession) bool {
	h.store.mu.RLock()
	defer h.store.mu.RUnlock()

	for key, watchedVersion := range tx.watchedKeys {
		currentVersion := h.store.currentKeyVersion[key]
		if currentVersion != watchedVersion {
			return false
		}
	}

	return true
}