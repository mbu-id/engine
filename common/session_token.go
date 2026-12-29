package common

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const defaultExpiry = time.Hour * 24 * 365

type TokenPair struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token,omitempty"`
}

type SessionClaims struct {
	UserID         string   `json:"user_id"`
	Username       string   `json:"username"`
	DisplayName    string   `json:"display_name"`
	Email          string   `json:"email"`
	CompanyID      string   `json:"company_id"`
	BranchID       string   `json:"branch_id"`
	BranchRegionID string   `json:"branch_region_id"`
	DepartmentID   string   `json:"department_id"`
	RoleID         string   `json:"role_id"`
	RoleName       string   `json:"role_name,omitempty"`
	Permissions    []string `json:"permission"`
	Type           string   `json:"type"`
	jwt.RegisteredClaims
}

// Global factory agar setiap service bisa menentukan tipe claim-nya
var claimFactory func() jwt.Claims

// Optional setter, hanya dipakai oleh service yang butuh klaim custom
func SetClaimFactory(factory func() jwt.Claims) {
	claimFactory = factory
}

// setExpiry — otomatis mengisi expiry ke semua claim termasuk yang embed SessionClaims.
func setExpiry(c jwt.Claims) {
	now := time.Now()
	exp := now.Add(defaultExpiry)

	switch v := c.(type) {
	case *SessionClaims:
		v.ExpiresAt = jwt.NewNumericDate(exp)
		v.IssuedAt = jwt.NewNumericDate(now)
	default:
		type hasBase interface{ GetBase() *SessionClaims }
		if h, ok := c.(hasBase); ok {
			base := h.GetBase()
			base.ExpiresAt = jwt.NewNumericDate(exp)
			base.IssuedAt = jwt.NewNumericDate(now)
		}
	}
}

// TokenEncode — otomatis set expiry (1 tahun) untuk semua struct turunan SessionClaims.
func TokenEncode(c jwt.Claims) (*TokenPair, error) {
	setExpiry(c)

	secret := os.Getenv("JWT_SECRET")
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, c)
	accessToken, err := token.SignedString([]byte(secret))
	if err != nil {
		return nil, err
	}

	return &TokenPair{AccessToken: accessToken}, nil
}

func TokenDecode(tokenStr string) (jwt.Claims, error) {
	secret := os.Getenv("JWT_SECRET")
	if secret == "" {
		secret = os.Getenv("JWT_KEY")
	}

	if secret == "" {
		return nil, errors.New("JWT secret not set")
	}

	// gunakan claimFactory kalau sudah diset di service
	var claims jwt.Claims
	if claimFactory != nil {
		claims = claimFactory()
	} else {
		claims = &SessionClaims{}
	}

	token, err := jwt.ParseWithClaims(
		tokenStr,
		claims,
		func(t *jwt.Token) (any, error) {
			return []byte(secret), nil
		},
	)

	if err != nil || !token.Valid {
		return nil, err
	}

	// 🔽 tambahan mapping untuk backward compatibility
	// 🔥 SAFE mapping
	var base *SessionClaims

	switch c := claims.(type) {
	case *SessionClaims:
		base = c
	case interface{ GetBase() *SessionClaims }:
		base = c.GetBase()
	}

	if base != nil {
		if mc, ok := token.Claims.(jwt.MapClaims); ok {
			if sub, ok := mc["sub"].(string); ok {
				base.Subject = sub
			}
			if username, ok := mc["username"].(string); ok {
				base.Username = username
			}
			if app, ok := mc["app"].(string); ok {
				base.Type = app
			}
			if sid, ok := mc["sid"].(string); ok {
				base.ID = sid
			}
			if cid, ok := mc["company_id"].(string); ok {
				base.CompanyID = cid
			}
			if bid, ok := mc["branch_id"].(string); ok {
				base.BranchID = bid
			}
			if brid, ok := mc["branch_region_id"].(string); ok {
				base.BranchRegionID = brid
			}
			if did, ok := mc["department_id"].(string); ok {
				base.DepartmentID = did
			}
			if rid, ok := mc["role_id"].(string); ok {
				base.RoleID = rid
			}
		}
	}

	return claims, nil
}

func getSession(ctx context.Context) (*SessionClaims, error) {
	sess := ctx.Value(ContextUserKey)
	if sess == nil {
		return nil, errors.New("context doesn't have any authorization")
	}

	// ✅ langsung cocok dengan *SessionClaims
	if v, ok := sess.(*SessionClaims); ok {
		return v, nil
	}

	// ✅ jika pakai custom claim (warehouse/order) yg embed SessionClaims
	rv := reflect.ValueOf(sess)
	if rv.Kind() == reflect.Ptr {
		elem := rv.Elem()
		if elem.Kind() == reflect.Struct {
			for i := 0; i < elem.NumField(); i++ {
				field := elem.Field(i)
				if field.CanInterface() && field.Type() == reflect.TypeOf(SessionClaims{}) {
					base := field.Interface().(SessionClaims)
					return &base, nil
				}
				// kalau field berupa pointer ke SessionClaims
				if field.CanInterface() && field.Type() == reflect.TypeOf(&SessionClaims{}) {
					if sc, ok := field.Interface().(*SessionClaims); ok {
						return sc, nil
					}
				}
			}
		}
	}

	return nil, errors.New("invalid session type")
}

// ValidTokenAnyPermission returns true if the context's session has ANY of the given perms.
// Wildcards supported: "*" (superadmin), "prefix.*" (all under prefix).
// Empty perms = no restriction (all authenticated users pass).
// Empty user perms = superadmin (grants everything).
func ValidTokenAnyPermission(ctx context.Context, perms ...string) bool {
	if len(perms) == 0 {
		return true
	}
	claim, err := getSession(ctx)
	if err != nil {
		return false
	}
	if len(claim.Permissions) == 0 {
		return true
	}
	for _, req := range perms {
		for _, p := range claim.Permissions {
			if p == "*" || p == req {
				return true
			}
			if strings.HasSuffix(p, ".*") {
				prefix := strings.TrimSuffix(p, ".*")
				if strings.HasPrefix(req, prefix+".") {
					return true
				}
			}
		}
	}
	return false
}

func ValidTokenPermission(ctx context.Context, perm string) bool {
	claim, err := getSession(ctx)
	if err != nil {
		return false
	}

	if len(claim.Permissions) == 0 {
		return true
	}

	for _, p := range claim.Permissions {
		if p == "*" {
			return true
		}

		if p == perm {
			return true
		}

		if strings.HasSuffix(p, ".*") {
			prefix := strings.TrimSuffix(p, ".*")
			if strings.HasPrefix(perm, prefix+".") {
				return true
			}
		}
	}

	return false
}
