import { execFileSync } from "node:child_process";
import { lookup } from "node:dns/promises";
import { readFileSync } from "node:fs";
import { isIP } from "node:net";
import { WORKER_UID } from "./managed-backend.js";

const firewallFamilies = ["iptables", "ip6tables"] as const;
const loopback = { iptables: "127.0.0.0/8", ip6tables: "::1/128" };

function browserOutputRules(destination: string): string[][] {
  const rules: string[][] = [];
  for (const uid of ["20001", "100000-1999999999"])
    for (const ports of ["3001", "42000:42999"])
      rules.push([
        "-d",
        destination,
        "-p",
        "tcp",
        "--dport",
        ports,
        "-m",
        "conntrack",
        "--ctstate",
        "NEW",
        "-m",
        "owner",
        "--uid-owner",
        uid,
        "-j",
        "REJECT",
      ]);
  return rules;
}

/** Run in the browser's private network namespace before admitting executions. */
export function installBrowserNetworkPolicy(run = execFileSync) {
  if (process.getuid?.() !== 0) throw Error("browser_network_host_required");
  for (const binary of firewallFamilies) {
    for (const rule of browserOutputRules(loopback[binary])) {
      try {
        run(binary, ["-w", "-C", "OUTPUT", ...rule], { stdio: "ignore" });
      } catch {
        run(binary, ["-w", "-I", "OUTPUT", ...rule], { stdio: "ignore" });
      }
    }
  }
}

/** Optional Chrome resolver restrictions; host egress policy remains the network security authority. */
export function normalizeAllowedDomains(value: unknown): string[] {
  if (value === undefined) return [];
  if (
    !Array.isArray(value) ||
    value.length > 64 ||
    value.some(
      (domain) =>
        typeof domain !== "string" ||
        domain.length > 253 ||
        !/^(\*\.)?([a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?\.)*[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?$/.test(
          domain,
        ),
    )
  )
    throw Error("browser_domains_invalid");
  return [...new Set(value.map((domain) => domain.toLowerCase()))].sort();
}

export interface StorageDestination {
  address: string;
  port: number;
}

/** Trusted deployment configuration, never populated from page or CDP input. */
export async function storageDestinations(
  environment = process.env,
  resolve = lookup,
): Promise<StorageDestination[]> {
  const destinations: StorageDestination[] = [];
  const resolveDestination = async (hostname: string, port: number) => {
    let timer: ReturnType<typeof setTimeout>;
    const addresses = await Promise.race([
      resolve(hostname, { all: true }),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(Error("timeout")), 30000);
      }),
    ]).finally(() => clearTimeout(timer));
    if (!addresses.length) throw Error();
    for (const { address } of addresses) {
      if (!isIP(address) || destinations.length >= 64) throw Error();
      destinations.push({ address, port });
    }
  };
  try {
    const configured = JSON.parse(environment.BROWSER_STORAGE_EGRESS ?? "[]");
    const hostnamePattern =
      /^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
    if (
      !Array.isArray(configured) ||
      configured.length > 32 ||
      configured.some(
        (item) =>
          !item ||
          !Number.isInteger(item.port) ||
          item.port < 1 ||
          item.port > 65535 ||
          (item.hostname === undefined
            ? !isIP(item.address)
            : item.address !== undefined ||
              typeof item.hostname !== "string" ||
              item.hostname.length > 253 ||
              !hostnamePattern.test(item.hostname)),
      )
    )
      throw Error();
    for (const { address, port, hostname } of configured) {
      if (hostname) await resolveDestination(`${hostname}.`, port);
      else {
        if (destinations.length >= 64) throw Error();
        destinations.push({ address, port });
      }
    }
    if (environment.BROWSER_PROFILE_STORE_ORIGIN) {
      const url = new URL(environment.BROWSER_PROFILE_STORE_ORIGIN);
      if (
        !["http:", "https:"].includes(url.protocol) ||
        url.username ||
        url.password ||
        url.pathname !== "/" ||
        url.search ||
        url.hash
      )
        throw Error();
      await resolveDestination(
        url.hostname.replace(/^\[|\]$/g, ""),
        Number(url.port || (url.protocol === "https:" ? 443 : 80)),
      );
    }
    return destinations;
  } catch {
    throw Error("browser_storage_egress_invalid");
  }
}

/** Managed workers serve one controller; untrusted pages cannot initiate private-network connections. */
export function installWorkerNetworkPolicy(
  run = execFileSync,
  resolvers = [
    ...readFileSync("/etc/resolv.conf", "utf8").matchAll(/^nameserver\s+(\S+)/gm),
  ].map((match) => match[1]),
  storage: StorageDestination[] = [],
) {
  const rules = {
    iptables: browserOutputRules(loopback.iptables),
    ip6tables: browserOutputRules(loopback.ip6tables),
  };
  const privateDestinations = {
    iptables: [
      "10.0.0.0/8",
      "172.16.0.0/12",
      "192.168.0.0/16",
      "169.254.0.0/16",
      "100.64.0.0/10",
      "0.0.0.0/8",
      "192.0.0.0/24",
      "198.18.0.0/15",
      "224.0.0.0/4",
      "240.0.0.0/4",
    ],
    ip6tables: ["fc00::/7", "fe80::/10", "::ffff:0:0/96", "ff00::/8", "64:ff9b::/96"],
  };
  for (const binary of firewallFamilies) {
    for (const uid of [20001, WORKER_UID]) {
      rules[binary].push([
        "-d",
        loopback[binary],
        "-p",
        "tcp",
        "--dport",
        "8081",
        "-m",
        "owner",
        "--uid-owner",
        String(uid),
        "-j",
        "REJECT",
      ]);
      rules[binary].push([
        "-m",
        "addrtype",
        "--dst-type",
        "LOCAL",
        "-p",
        "tcp",
        "--dport",
        "8081",
        "-m",
        "owner",
        "--uid-owner",
        String(uid),
        "-j",
        "REJECT",
      ]);
    }
    for (const destination of privateDestinations[binary])
      rules[binary].push([
        "-d",
        destination,
        "-m",
        "conntrack",
        "--ctstate",
        "NEW",
        "-j",
        "REJECT",
      ]);
  }
  const validatedStorage: Array<{
    binary: "iptables" | "ip6tables";
    address: string;
    port: number;
  }> = [];
  for (const { address, port } of storage) {
    const family = isIP(address);
    if (!family || !Number.isInteger(port) || port < 1 || port > 65535)
      throw Error("browser_storage_egress_invalid");
    const binary = family === 6 ? "ip6tables" : "iptables";
    validatedStorage.push({ binary, address, port });
    // Explicitly deny browser UIDs even when storage endpoints live outside private CIDRs.
    for (const uid of [20001, WORKER_UID])
      rules[binary].push([
        "-d",
        address,
        "-p",
        "tcp",
        "--dport",
        String(port),
        "-m",
        "owner",
        "--uid-owner",
        String(uid),
        "-j",
        "REJECT",
      ]);
  }
  // Allow only configured DNS resolvers; destination connections stay subject to the private-network deny.
  for (const resolver of new Set(resolvers)) {
    const family = isIP(resolver);
    if (!family) throw Error("browser_dns_configuration_invalid");
    for (const protocol of ["udp", "tcp"])
      rules[family === 6 ? "ip6tables" : "iptables"].push([
        "-d",
        resolver,
        "-p",
        protocol,
        "--dport",
        "53",
        "-j",
        "ACCEPT",
      ]);
  }
  // Archive access is limited to exact destinations and the current runtime identity.
  for (const { binary, address, port } of validatedStorage) {
    rules[binary].push([
      "-d",
      address,
      "-p",
      "tcp",
      "--dport",
      String(port),
      "-m",
      "owner",
      "--uid-owner",
      String(process.getuid()),
      "-j",
      "ACCEPT",
    ]);
  }
  // Each insert prepends a rule. Keep DNS and storage exceptions above our denies
  // and leave existing CNI chains and rules intact.
  for (const binary of firewallFamilies)
    run(`${binary}-restore`, ["-w", "--noflush"], {
      input: [
        "*filter",
        ...rules[binary].map((rule) => `-I OUTPUT ${rule.join(" ")}`),
        "COMMIT",
        "",
      ].join("\n"),
      stdio: ["pipe", "ignore", "ignore"],
    });
}
