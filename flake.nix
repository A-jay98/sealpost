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
          vendorHash = "sha256-5YhQl/wmRvL4lJ9Ar1DWVzHraIURdP+5OzFPRKvrLPo=";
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

      checks = forAll (pkgs:
        let
          sealpost = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
          fakebot = sealpost.overrideAttrs (_: {
            pname = "sealpost-fakebot";
            subPackages = [ "internal/telegramtest/cmd/fakebot" ];
            doCheck = false;
          });
          linux = pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux;
        in
        linux {
          module-assertions = import ./nix/tests/assertions.nix { inherit pkgs self; };
          vm = import ./nix/tests/vm.nix { inherit pkgs self fakebot; };
        } // {
        package = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
        lint = self.packages.${pkgs.stdenv.hostPlatform.system}.default.overrideAttrs (old: {
          pname = "sealpost-lint";
          nativeBuildInputs = (old.nativeBuildInputs or [ ]) ++ [ pkgs.golangci-lint ];
          doCheck = false;
          buildPhase = ''
            runHook preBuild
            export HOME=$TMPDIR GOCACHE=$TMPDIR/go-cache GOLANGCI_LINT_CACHE=$TMPDIR/lint-cache
            golangci-lint run ./...
            runHook postBuild
          '';
          installPhase = "touch $out";
        });
      });
    };
}
