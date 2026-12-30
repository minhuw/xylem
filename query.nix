# Pure Nix `query { role, options }` for Xylem's Rhea v1 workload contract.
# Derives `optionsSchema` directly from `schema/profile.schema.json` and emits
# plain JSON data (no Nix store paths).
{ lib }:
let
  baseSchema = builtins.fromJSON (builtins.readFile ./schema/profile.schema.json);

  ceilDiv = a: b: (a + b - 1) / b;
  nextMultipleOf = v: m: ceilDiv v m * m;
  nextPowerOfTwo =
    n:
    let go = p: if p >= n then p else go (p * 2); in
    if n <= 1 then 1 else go 1;

  ealReservePages = 32;

  # Per-queue 2 MiB hugepages for `ntcp` backend "dpdk", matching
  # `xylem-transport/src/ntcp/dpdk.rs` (`PortMemory::new` + `mbuf_data_size` + `ring_bytes`).
  dpdkQueuePages2M =
    mtu: mbufs: rxDesc:
    let
      dataSize = lib.min 65407 (lib.max 2048 (nextMultipleOf (mtu + 26) 1024));
      rawLines = ceilDiv (64 + nextMultipleOf (256 + dataSize) 8) 64;
      lines = if (rawLines / 2) * 2 == rawLines then rawLines + 1 else rawLines;
      mbuf = lines * 64;
      pageSize = 2097152;
      perPage = pageSize / mbuf;
      n = lib.max 1 mbufs;
      objects =
        if perPage == 0 then nextMultipleOf mbuf pageSize * n
        else
          let last = (n - 1) - ((n - 1) / perPage) * perPage + 1; in
          last * mbuf + ((n - last) / perPage) * pageSize + mbuf - 1;
      pool = objects + (192 + 128 * 8256 + 64) + (384 + (nextPowerOfTwo (n + 1)) * 8);
      perQueue = pool + 64 * (65536 + 64 + 128) + lib.max 1048576 ((rxDesc + 1024) * 512);
    in
    ceilDiv perQueue pageSize;

  removeReq = keys: builtins.filter (k: !(builtins.elem k keys));
  baseDefs = baseSchema."$defs";

  localIpStartProp = {
    description = "Starting IPv4 address for per-thread local_ips when local_ips is omitted";
    type = "string";
    format = "ipv4";
  };

  requireLocalIpSource = {
    oneOf = [
      { required = [ "local_ips" ]; }
      { required = [ "local_ip_start" ]; }
    ];
  };

  optionsDefs = baseDefs // {
    ExperimentConfig = baseDefs.ExperimentConfig // {
      required = removeReq [ "name" ] (baseDefs.ExperimentConfig.required or [ ]);
    };
    OutputConfig = baseDefs.OutputConfig // {
      required = removeReq [ "file" ] (baseDefs.OutputConfig.required or [ ]);
    };
    TrafficGroupConfig = baseDefs.TrafficGroupConfig // {
      required = removeReq [ "target" "threads" ] (baseDefs.TrafficGroupConfig.required or [ ]);
    };
    TimestampSourceConfig = baseDefs.TimestampSourceConfig // {
      oneOf = baseDefs.TimestampSourceConfig.oneOf ++ [
        {
          description = "Shorthand for NIC hardware timestamps on the allocated endpoint interface";
          type = "string";
          const = "hardware";
        }
      ];
    };
    NtcpConfig = baseDefs.NtcpConfig // {
      allOf = [
        {
          "if" = { properties.backend.const = "dpdk"; required = [ "backend" ]; };
          "then" = { required = [ "dpdk" ]; properties.dpdk.type = "object"; };
        }
        {
          "if" = { properties.backend.const = "mlx5"; required = [ "backend" ]; };
          "then" = { required = [ "mlx5" ]; properties.mlx5.type = "object"; };
        }
      ];
    };
    NtcpDpdk = baseDefs.NtcpDpdk // requireLocalIpSource // {
      required = removeReq [ "device" "local_ips" "prefix_len" ] (baseDefs.NtcpDpdk.required or [ ]);
      properties = baseDefs.NtcpDpdk.properties // {
        local_ip_start = localIpStartProp;
        device_args = {
          description = "Optional DPDK PMD devargs appended to endpoint.nic.pci when device is omitted";
          type = [ "string" "null" ];
        };
      };
    };
    NtcpMlx5 = baseDefs.NtcpMlx5 // requireLocalIpSource // {
      required = removeReq [ "device" "local_ips" "prefix_len" ] (baseDefs.NtcpMlx5.required or [ ]);
      properties = baseDefs.NtcpMlx5.properties // {
        local_ip_start = localIpStartProp;
      };
    };
  };

  optionsSchema = baseSchema // {
    required = removeReq [ "experiment" "output" ] (baseSchema.required or [ ]);
    properties = baseSchema.properties // {
      port = {
        description = "Default target port for traffic groups that omit target";
        type = [ "integer" "null" ];
        minimum = 1;
        maximum = 65535;
      };
      peer = {
        description = "Peer role name in plan.peers for traffic groups that omit target (defaults to 'server' or the sole peer)";
        type = [ "string" "null" ];
        minLength = 1;
      };
      threads = {
        description = "Default worker thread count for traffic groups that omit threads";
        type = [ "integer" "null" ];
        minimum = 1;
      };
    };
    "$defs" = optionsDefs;
  };

  isLocalTarget =
    target:
    builtins.isString target
    && (lib.hasPrefix "127." target || lib.hasPrefix "localhost:" target || lib.hasPrefix "[::1]:" target || lib.hasPrefix "/" target);

  makeQuery =
    { variant ? "default", features ? [ "evalsync" ] }:
    let
      hasFeature = f: builtins.elem f features || (f == "ntcp" && (builtins.elem "ntcp-dpdk" features || builtins.elem "ntcp-mlx5" features));
    in
    { role ? "client", options ? { } }:
    let
      _checkInputs =
        assert lib.assertMsg (builtins.isString role && role != "") "query: role must be a non-empty string";
        assert lib.assertMsg (builtins.isAttrs options) "query: options must be an attribute set";
        true;

      groups =
        if options ? traffic_groups && builtins.isList options.traffic_groups then
          builtins.filter builtins.isAttrs options.traffic_groups
        else
          [ ];

      defaultThreads =
        if options ? threads && builtins.isInt options.threads && options.threads >= 1 then options.threads else 1;

      allSlots = lib.sort builtins.lessThan (lib.unique (lib.concatMap (g: if builtins.isList (g.threads or null) then g.threads else [ ]) groups));
      slotIndex = s: lib.lists.findFirstIndex (x: x == s) 0 allSlots;
      groupIndices =
        g:
        if builtins.isList (g.threads or null) then map slotIndex g.threads
        else lib.range 0 (defaultThreads - 1);
      allIndices = lib.unique (lib.concatMap groupIndices groups);
      cpus = if groups == [ ] then defaultThreads else lib.max 1 (builtins.length allIndices);

      ntcp = if builtins.isAttrs (options.ntcp or null) then options.ntcp else null;
      ntcpBackend = if ntcp != null && builtins.isString (ntcp.backend or null) then ntcp.backend else "tun";
      ntcpDpdk = if ntcp != null && builtins.isAttrs (ntcp.dpdk or null) then ntcp.dpdk else { };

      transports = map (g: if builtins.isString (g.transport or null) then g.transport else "tcp") groups;
      usesNtcp = builtins.elem "ntcp" transports;
      usesRdma = builtins.elem "rdma" transports;

      impliedDpdk = (usesNtcp && ntcpBackend == "dpdk") || (groups == [ ] && ((ntcp != null && ntcpBackend == "dpdk") || (ntcp == null && hasFeature "ntcp-dpdk")));
      impliedMlx5 = (usesNtcp && ntcpBackend == "mlx5") || (groups == [ ] && ntcp != null && ntcpBackend == "mlx5");
      impliedRdma = usesRdma || (groups == [ ] && ntcp == null && !(hasFeature "ntcp-dpdk") && hasFeature "rdma");

      _checkFeatures =
        assert lib.assertMsg (!(usesNtcp && ntcpBackend == "dpdk") || hasFeature "ntcp-dpdk")
          "query: package '${variant}' does not include feature 'ntcp-dpdk'; use packages.<system>.ntcp-dpdk";
        assert lib.assertMsg (!(usesNtcp && ntcpBackend == "mlx5") || hasFeature "ntcp-mlx5")
          "query: package '${variant}' does not include feature 'ntcp-mlx5'; use packages.<system>.ntcp-dpdk";
        assert lib.assertMsg (!(usesNtcp && ntcpBackend == "tun") || hasFeature "ntcp")
          "query: package '${variant}' does not include feature 'ntcp'; use packages.<system>.ntcp-dpdk";
        assert lib.assertMsg (!usesRdma || hasFeature "rdma")
          "query: package '${variant}' does not include feature 'rdma'; use packages.<system>.rdma";
        true;

      ntcpIndices = lib.unique (lib.concatMap groupIndices (builtins.filter (g: (g.transport or "tcp") == "ntcp") groups));
      ntcpThreads = if groups == [ ] then cpus else lib.max 1 (builtins.length ntcpIndices);

      ealArgs = if builtins.isList (ntcpDpdk.eal_args or null) then ntcpDpdk.eal_args else [ ];
      noHuge = builtins.elem "--no-huge" ealArgs;
      mtu = if ntcp != null && builtins.isInt (ntcp.mtu or null) && ntcp.mtu > 0 then ntcp.mtu else 1500;
      mbufs = if builtins.isInt (ntcpDpdk.mbufs_per_queue or null) && ntcpDpdk.mbufs_per_queue > 0 then ntcpDpdk.mbufs_per_queue else 16383;
      rxDesc = if builtins.isInt (ntcpDpdk.rx_desc or null) && ntcpDpdk.rx_desc > 0 then ntcpDpdk.rx_desc else 1024;
      queuePages = dpdkQueuePages2M mtu mbufs rxDesc;

      hugepages =
        if impliedDpdk && !noHuge then
          { "1G" = 0; "2M" = ntcpThreads * queuePages + ealReservePages; }
        else
          { };

      needsKernelNic =
        (groups != [ ] && lib.any (g: let t = if builtins.isString (g.transport or null) then g.transport else "tcp"; in (t == "tcp" || t == "udp") && !(isLocalTarget (g.target or null))) groups)
        || (groups == [ ] && !impliedDpdk && !impliedMlx5 && !impliedRdma && ntcp == null);

      device =
        if impliedDpdk then
          if builtins.isString (ntcpDpdk.device or null) && lib.hasPrefix "net_" ntcpDpdk.device then null
          else { kind = "nic"; driver = "dpdk"; }
        else if impliedMlx5 || impliedRdma then
          { kind = "nic"; driver = "rdma"; }
        else if needsKernelNic then
          { kind = "nic"; driver = "kernel"; }
        else
          null;
    in
    assert _checkInputs && _checkFeatures;
    {
      version = 1;
      needs = { inherit cpus hugepages device; };
      inherit optionsSchema;
      planArgv = [ "bin/xylem-plan" ] ++ lib.optionals (hugepages != { }) [ "--dpdk-queue-pages" (toString queuePages) ];
    };
in
{
  inherit dpdkQueuePages2M ealReservePages makeQuery optionsSchema;
}
