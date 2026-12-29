import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { installBrowserNetworkPolicy } from "../dist/network-policy.js";
import { browserSeccomp } from "../dist/prepare-seccomp.js";

test("seccomp resolves capability rules for both architectures without allowing mount", () => {
  const source = JSON.parse(
    readFileSync(new URL("../config/seccomp-source.json", import.meta.url)),
  );
  for (const architecture of ["x64", "arm64"]) {
    const profile = browserSeccomp(source, architecture);
    assert.equal(profile.defaultAction, "SCMP_ACT_ERRNO");
    assert(profile.syscalls.some((rule) => rule.names.includes("chroot")));
    assert(!profile.syscalls.some((rule) => rule.names.includes("mount")));
    assert(!profile.syscalls.some((rule) => rule.includes || rule.excludes));
  }
});

test("network isolation rejects unprivileged installation", {
  skip: process.getuid?.() === 0,
}, () => {
  assert.throws(() => installBrowserNetworkPolicy(), /host_required/);
});

test("domain resolver policy accepts bounded host patterns and rejects launch-argument injection", async () => {
  const { normalizeAllowedDomains } = await import("../dist/network-policy.js");
  assert.deepEqual(
    normalizeAllowedDomains(["EXAMPLE.COM", "*.example.com", "example.com"]),
    ["*.example.com", "example.com"],
  );
  assert.deepEqual(normalizeAllowedDomains([]), []);
  for (const value of [
    ["example.com, EXCLUDE *"],
    ["https://example.com"],
    ["-bad.example"],
    ["example.com:443"],
    Array(65).fill("example.com"),
  ])
    assert.throws(() => normalizeAllowedDomains(value), /domains_invalid/);
});

test("managed startup prepends both firewall families in two no-flush batches", async () => {
  const { installWorkerNetworkPolicy } = await import("../dist/network-policy.js");
  const { WORKER_UID } = await import("../dist/managed-backend.js");
  const calls = [];
  installWorkerNetworkPolicy(
    (binary, args, options) => calls.push([binary, args, options.input]),
    ["10.43.0.10", "fd00::53", "10.43.0.10"],
    [
      { address: "10.42.1.2", port: 9083 },
      { address: "fd00::2", port: 9443 },
    ],
  );
  assert.deepEqual(
    calls.map(([binary]) => binary),
    ["iptables-restore", "ip6tables-restore"],
  );
  for (const [binary, args, input] of calls) {
    assert.deepEqual(args, ["-w", "--noflush"]);
    const ipv6 = binary === "ip6tables-restore";
    const [table, ...rules] = input.trimEnd().split("\n");
    assert.equal(table, "*filter");
    assert.equal(rules.pop(), "COMMIT");
    assert(rules.every((rule) => rule.startsWith("-I OUTPUT ")));
    const resolver = ipv6 ? "fd00::53" : "10.43.0.10";
    const storage = ipv6 ? "fd00::2" : "10.42.1.2";
    const port = ipv6 ? 9443 : 9083;
    const loopback = ipv6 ? "::1/128" : "127.0.0.0/8";
    assert.deepEqual(
      rules.filter((rule) => rule.endsWith("-j ACCEPT")),
      [
        `-I OUTPUT -d ${resolver} -p udp --dport 53 -j ACCEPT`,
        `-I OUTPUT -d ${resolver} -p tcp --dport 53 -j ACCEPT`,
        `-I OUTPUT -d ${storage} -p tcp --dport ${port} -m owner --uid-owner ${process.getuid()} -j ACCEPT`,
      ],
    );
    // Each insert is at the front, so storage and DNS must follow the deny rules in input.
    assert(rules.slice(0, -3).every((rule) => rule.endsWith("-j REJECT")));
    assert(
      rules.includes(
        `-I OUTPUT -d ${ipv6 ? "64:ff9b::/96" : "240.0.0.0/4"} -m conntrack --ctstate NEW -j REJECT`,
      ),
    );
    for (const uid of [20001, WORKER_UID]) {
      assert(
        rules.includes(
          `-I OUTPUT -d ${loopback} -p tcp --dport 8081 -m owner --uid-owner ${uid} -j REJECT`,
        ),
      );
      assert(
        rules.includes(
          `-I OUTPUT -m addrtype --dst-type LOCAL -p tcp --dport 8081 -m owner --uid-owner ${uid} -j REJECT`,
        ),
      );
      assert(
        rules.includes(
          `-I OUTPUT -d ${storage} -p tcp --dport ${port} -m owner --uid-owner ${uid} -j REJECT`,
        ),
      );
    }
    for (const uid of ["20001", "100000-1999999999"]) {
      for (const ports of ["3001", "42000:42999"])
        assert(
          rules.includes(
            `-I OUTPUT -d ${loopback} -p tcp --dport ${ports} -m conntrack --ctstate NEW -m owner --uid-owner ${uid} -j REJECT`,
          ),
        );
    }
  }
});

test("managed startup rejects invalid rules before writing any firewall batch", async () => {
  const { installWorkerNetworkPolicy } = await import("../dist/network-policy.js");
  const run = () => assert.fail("Firewall should not be changed");
  assert.throws(
    () => installWorkerNetworkPolicy(run, ["not-an-address"]),
    /browser_dns_configuration_invalid/,
  );
  assert.throws(
    () =>
      installWorkerNetworkPolicy(
        run,
        [],
        [{ address: "10.42.1.2\nCOMMIT", port: 9083 }],
      ),
    /browser_storage_egress_invalid/,
  );
});

test("storage egress resolves the configured origin and validates explicit endpoints", async () => {
  const { storageDestinations } = await import("../dist/network-policy.js");
  assert.deepEqual(await storageDestinations({}), []);
  assert.deepEqual(
    await storageDestinations(
      {
        BROWSER_STORAGE_EGRESS: JSON.stringify([
          { address: "fd00::1", port: 9083 },
          { hostname: "s3.example.com", port: 443 },
        ]),
        BROWSER_PROFILE_STORE_ORIGIN: "https://storage.example:9443/",
      },
      async (hostname, options) => {
        assert.deepEqual(options, { all: true });
        if (hostname === "s3.example.com.")
          return [{ address: "100.64.80.160" }, { address: "100.97.57.233" }];
        assert.equal(hostname, "storage.example");
        return [{ address: "10.42.1.2" }];
      },
    ),
    [
      { address: "fd00::1", port: 9083 },
      { address: "100.64.80.160", port: 443 },
      { address: "100.97.57.233", port: 443 },
      { address: "10.42.1.2", port: 9443 },
    ],
  );
  for (const value of [
    "null",
    "{}",
    '[{"address":"10.0.0.0/8","port":8082}]',
    '[{"address":"127.0.0.1","port":0}]',
    '[{"hostname":"*.example.com","port":443}]',
    '[{"hostname":"s3.example.com","address":"100.64.80.160","port":443}]',
  ])
    await assert.rejects(
      storageDestinations({ BROWSER_STORAGE_EGRESS: value }),
      /egress_invalid/,
    );
  await assert.rejects(
    storageDestinations({ BROWSER_PROFILE_STORE_ORIGIN: "http://store:8082/path" }),
    /egress_invalid/,
  );
  await assert.rejects(
    storageDestinations(
      { BROWSER_PROFILE_STORE_ORIGIN: "http://store:8082" },
      async () => {
        throw Error("unavailable");
      },
    ),
    /egress_invalid/,
  );
});
