// Module lib holds the stable style libraries on the contract: rate limits
// on calls (ratelimit) and a start guard (guard). It is apart from the root
// so an app downloads them only when it imports them.
module github.com/ubgo/workflow/lib

go 1.24.0

require github.com/ubgo/workflow v0.0.0

// The core is not tagged at v0.3 yet; the release tags it first and then
// requires that tag here, without this replace.
replace github.com/ubgo/workflow => ../
