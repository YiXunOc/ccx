package channels

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/gin-gonic/gin"
)

func (h *Handler) UpdateKeyRelativePrices(c *gin.Context) {
	var req struct {
		Items []struct {
			ChannelUID            string          `json:"channelUid"`
			KeyHash               string          `json:"keyHash"`
			RelativePrice         json.RawMessage `json:"relativePrice"`
			PreviousRelativePrice json.RawMessage `json:"previousRelativePrice"`
		} `json:"items"`
	}
	decoder := json.NewDecoder(c.Request.Body)
	var extra json.RawMessage
	if decoder.Decode(&req) != nil || decoder.Decode(&extra) != io.EOF {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid relative price request"})
		return
	}
	items := make([]config.ChannelKeyRelativePriceUpdate, 0, len(req.Items))
	for _, raw := range req.Items {
		item := config.ChannelKeyRelativePriceUpdate{ChannelUID: raw.ChannelUID, KeyHash: raw.KeyHash, ComparePrevious: raw.PreviousRelativePrice != nil}
		if json.Unmarshal(raw.RelativePrice, &item.RelativePrice) != nil ||
			(item.ComparePrevious && json.Unmarshal(raw.PreviousRelativePrice, &item.PreviousRelativePrice) != nil) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "relativePrice is required and prices must be numbers or null"})
			return
		}
		items = append(items, item)
	}
	updated, err := h.cm.UpdateChannelKeyRelativePrices(items)
	switch {
	case errors.Is(err, config.ErrInvalidChannelKeyRelativePrice):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case errors.Is(err, config.ErrStaleChannelKeyRelativePrice):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to save relative prices"})
	default:
		c.JSON(http.StatusOK, gin.H{"updated": updated})
	}
}
