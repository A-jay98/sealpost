self:
{ lib, ... }:
{
  options.services.sealpost = {
    enable = lib.mkEnableOption "sealpost";
  };
}
