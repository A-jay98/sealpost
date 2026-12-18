{
  description = "sealpost: seal anything from anywhere, post it anywhere";

  inputs.nixpkgs.url = "https://releases.nixos.org/nixos/unstable/nixos-27.05pre1143916.23bf3288d87f/nixexprs.tar.xz";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAll (pkgs: rec {
        sealpost = pkgs.buildGoModule {
          pname = "sealpost";
          version = "0.0.0-pre";
          src = ./.;
          vendorHash = null;
          subPackages = [ "cmd/sealpost" ];
          meta = {
            description = "Seal artifacts and post them anywhere";
            license = pkgs.lib.licenses.agpl3Only;
            mainProgram = "sealpost";
          };
        };
        default = sealpost;
      });

      nixosModules.default = import ./nix/module.nix self;

      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [ go gopls golangci-lint age zstd ];
        };
      });

      checks = forAll (pkgs: {
        package = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
        lint = pkgs.stdenv.mkDerivation {
          name = "sealpost-lint";
          src = ./.;
          nativeBuildInputs = with pkgs; [ go golangci-lint ];
          buildPhase = ''
            export HOME=$TMPDIR GOCACHE=$TMPDIR/go-cache GOFLAGS=-mod=mod
            golangci-lint run ./...
          '';
          installPhase = "touch $out";
        };
      });
    };
}
