{
  description = "Koma Server - standalone Rust manga server (Suwayomi-compatible)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
    in
    {
      packages = forAllSystems (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          koma-server = pkgs.rustPlatform.buildRustPackage {
            pname = "koma-server";
            version = "0.3.0";
            src = pkgs.lib.cleanSource ./.;
            cargoLock.lockFile = ./Cargo.lock;
            cargoBuildFlags = [
              "--manifest-path"
              "app/Cargo.toml"
              "--bin"
              "koma-server"
            ];
            doCheck = false;

            meta = with pkgs.lib; {
              description = "Standalone Rust manga server (Suwayomi-compatible)";
              homepage = "https://github.com/koma-reader/koma-server";
              license = licenses.mpl20;
              mainProgram = "koma-server";
            };
          };
        in
        {
          default = koma-server;
          inherit koma-server;
        }
      );

      devShells = forAllSystems (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
        in
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              rustc
              cargo
              rustfmt
              clippy
            ];
          };
        }
      );

      nixosModules = rec {
        default = koma-server;
        koma-server =
          {
            config,
            lib,
            pkgs,
            ...
          }:
          let
            cfg = config.services.koma-server;
          in
          {
            options.services.koma-server = {
              enable = lib.mkEnableOption "Koma Server";

              package = lib.mkOption {
                type = lib.types.package;
                default = self.packages.${pkgs.stdenv.hostPlatform.system}.koma-server;
                description = "The koma-server package to run.";
              };

              port = lib.mkOption {
                type = lib.types.port;
                default = 4567;
                description = "TCP port to listen on.";
              };

              dataDir = lib.mkOption {
                type = lib.types.path;
                default = "/var/lib/koma-server";
                description = "Directory for server data, database, and downloads.";
              };

              extraArgs = lib.mkOption {
                type = lib.types.listOf lib.types.str;
                default = [ ];
                description = "Extra -D system property arguments passed to koma-server.";
              };
            };

            config = lib.mkIf cfg.enable {
              systemd.services.koma-server = {
                description = "Koma Server";
                wantedBy = [ "multi-user.target" ];
                after = [ "network-online.target" ];
                wants = [ "network-online.target" ];

                serviceConfig = {
                  DynamicUser = true;
                  StateDirectory = "koma-server";
                  ExecStart = lib.escapeShellArgs (
                    [
                      (lib.getExe cfg.package)
                      "-Dsuwayomi.tachidesk.config.server.rootDir=${cfg.dataDir}"
                      "-Dsuwayomi.tachidesk.config.server.port=${toString cfg.port}"
                      "-Dsuwayomi.tachidesk.config.server.initialOpenInBrowserEnabled=false"
                    ]
                    ++ cfg.extraArgs
                  );
                  Restart = "on-failure";
                  RestartSec = 5;
                };
              };
            };
          };
      };
    };
}
