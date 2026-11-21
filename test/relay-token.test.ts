import test from "node:test";
import assert from "node:assert/strict";
import { relayTokenFor } from "../src/relay/egress";

// A self-hosted relay can demand a shared secret; the Vercel fleet cannot be told one
// (it forwards unknown headers upstream), so the token must be scoped by host.
const OLD = { token: process.env.BANSOS_RELAY_TOKEN, hosts: process.env.BANSOS_RELAY_TOKEN_HOSTS };

function set(token: string | undefined, hosts?: string) {
  if (token === undefined) delete process.env.BANSOS_RELAY_TOKEN;
  else process.env.BANSOS_RELAY_TOKEN = token;
  if (hosts === undefined) delete process.env.BANSOS_RELAY_TOKEN_HOSTS;
  else process.env.BANSOS_RELAY_TOKEN_HOSTS = hosts;
}

function restore() {
  if (OLD.token === undefined) delete process.env.BANSOS_RELAY_TOKEN;
  else process.env.BANSOS_RELAY_TOKEN = OLD.token;
  if (OLD.hosts === undefined) delete process.env.BANSOS_RELAY_TOKEN_HOSTS;
  else process.env.BANSOS_RELAY_TOKEN_HOSTS = OLD.hosts;
}

test("no token configured sends no header (the open-relay contract)", () => {
  set(undefined);
  try {
    assert.equal(relayTokenFor("https://wxujvp-25626.go.altare.global"), null);
  } finally {
    restore();
  }
});

test("defaults to the Altare go host so the Vercel fleet never sees the secret", () => {
  set("s3cret");
  try {
    assert.equal(relayTokenFor("https://wxujvp-25626.go.altare.global"), "s3cret");
    assert.equal(relayTokenFor("https://bansos-relay-nu.vercel.app"), null);
    assert.equal(relayTokenFor("https://bansos-relay-ko4fpnb0-rai-pramana.cloady.io"), null);
  } finally {
    restore();
  }
});

test("matches subdomains of a configured host but not lookalikes", () => {
  set("s3cret", "altare.global");
  try {
    assert.equal(relayTokenFor("https://wxujvp-25626.go.altare.global"), "s3cret");
    assert.equal(relayTokenFor("https://evil-altare.global"), null);
    assert.equal(relayTokenFor("https://altare.global.evil.test"), null);
  } finally {
    restore();
  }
});

test("honours a comma-separated host list", () => {
  set("s3cret", "go.altare.global, relay.example.test");
  try {
    assert.equal(relayTokenFor("https://relay.example.test"), "s3cret");
    assert.equal(relayTokenFor("https://other.test"), null);
  } finally {
    restore();
  }
});

test("an unparseable relay url yields no header instead of throwing mid-request", () => {
  set("s3cret");
  try {
    assert.equal(relayTokenFor("not a url"), null);
  } finally {
    restore();
  }
});
