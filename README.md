# RobotMind Fiber for Home Assistant

Install this repository as a custom HACS integration, then add **RobotMind Fiber**
in Home Assistant. In Fiber UI, open Integrations → Home Assistant, generate a
pairing code, and enter it with the Fiber API URL, `https://api.recuriant.com`.
The integration opens an outbound connection; Home Assistant never needs a
public inbound port.

On upgrade, an existing entry using the former public Fiber API hostname moves
to `https://api.recuriant.com` with its original pairing. Custom server URLs
stay as configured.
RobotMind Fiber integration for Home Assistant
