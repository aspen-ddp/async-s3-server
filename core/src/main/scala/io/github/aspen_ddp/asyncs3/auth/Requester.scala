package io.github.aspen_ddp.asyncs3.auth

/** Who made a request that no key signed. It is no account, and has no rights but what everyone has. */
case object Anonymous

/** Who asks: an account, by one of its keys, or nobody known. */
type Requester = AccountId | Anonymous.type
