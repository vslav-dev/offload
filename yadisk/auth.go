package yadisk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// authError: the token endpoint refused every refresh token. Retrying will not help; the credentials need fixing.
type authError struct{ err error }

func (e *authError) Error() string { return "yadisk authorization: " + e.err.Error() }
func (e *authError) Unwrap() error { return e.err }

var errRejected = errors.New("refresh token rejected")

// token returns the access token, obtaining one first if there is none. One caller refreshes at a time.
func (c *Client) token(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.access != "" {
		return c.access, nil
	}

	// The latest refresh token first, the configured one as the fallback.
	candidates := []string{c.refresh}
	if c.refresh != c.cfg.RefreshToken {
		candidates = append(candidates, c.cfg.RefreshToken)
	}
	var rejected error
	for _, refresh := range candidates {
		access, newRefresh, err := c.exchange(ctx, refresh)
		if errors.Is(err, errRejected) {
			rejected = err
			continue
		}
		if err != nil {
			return "", err
		}
		c.access = access
		c.refresh = refresh
		if newRefresh != "" {
			c.refresh = newRefresh
		}
		return access, nil
	}
	return "", &authError{rejected}
}

// expire forgets the access token the API just refused, unless another caller has already replaced it.
func (c *Client) expire(rejected string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.access == rejected {
		c.access = ""
	}
}

func (c *Client) exchange(ctx context.Context, refresh string) (access, newRefresh string, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.CallTimeout)
	defer cancel()
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refresh},
		"client_id":     {c.cfg.ClientID},
		"client_secret": {c.cfg.ClientSecret},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.http.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnauthorized {
		return "", "", fmt.Errorf("%w: %w", errRejected, readAPIError(resp))
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", readAPIError(resp)
	}
	var payload struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", "", fmt.Errorf("decode token answer: %w", err)
	}
	if payload.AccessToken == "" {
		return "", "", errors.New("token answer has no access token")
	}
	return payload.AccessToken, payload.RefreshToken, nil
}
