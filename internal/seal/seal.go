// Package seal marks exported methods that only this module may call. The
// router lives in another package than the types it drives, so its methods must
// be exported, but they are not public API.
package seal

// Token is the argument of a sealed method. Other modules cannot name it, so
// they cannot call the method directly.
type Token struct{ _ sealed }

type sealed struct{}
