# Radioman stream sources: NMEA 0183/AIS and CAN/NMEA 2000 ingress.
# Both publish only unibus.stream.event.v1 under the stream-source
# capability; consumers lease streams via unibus.stream.interest.v1.
# CAN stays listen-only: this grant is about publishing to Unibus,
# never transmitting onto a CAN bus.
def node($id):
  {producer_id:$id, token_file:("/etc/unibus/"+$id+".token"),
   zones:["home"], capabilities:["unibus.stream.source"],
   publishes:["unibus.stream.event.v1"], publish_zones:["home"]};
if any(.nodes[]; .producer_id == "radioman-nmea" or .producer_id == "radioman-can")
then error("Radioman already configured; inspect existing grants instead of overwriting")
else
  .nodes += [node("radioman-nmea"), node("radioman-can")]
end
