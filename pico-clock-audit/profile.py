"""PICO three-region clock audit with a routed experimental data path."""
import geni.portal as portal
import geni.rspec.pg as pg
import geni.rspec.igext

context = portal.Context()
request = context.makeRequestRSpec()
nodes = {}
for role, site, aggregate in (
    ("source", "Router", "utah.cloudlab.us"),
    ("router-2", "Router", "utah.cloudlab.us"),
    ("sink-1", "FirstSink", "wisc.cloudlab.us"),
    ("sink-2", "SecondSink", "clemson.cloudlab.us"),
):
    node = request.RawPC(role)
    node.component_manager_id = "urn:publicid:IDN+" + aggregate + "+authority+cm"
    node.Site(site)
    nodes[role] = node


def attach(link, role, nic, address):
    iface = nodes[role].addInterface(nic)
    iface.addAddress(pg.IPv4Address(address, "255.255.255.252"))
    link.addInterface(iface)


ingress = request.Link("source-router")
attach(ingress, "source", "data", "10.237.0.1")
attach(ingress, "router-2", "ingress", "10.237.0.2")
nodes["router-2"].addService(pg.Execute(shell="sh", command="sudo sysctl -w net.ipv4.ip_forward=1"))
for branch in (1, 2):
    sink = "sink-%d" % branch
    prefix = "10.237.%d." % branch
    link = request.StitchedLink("router-" + sink)
    link.vlan_tagging = True
    link.best_effort = True
    attach(link, "router-2", "out%d" % branch, prefix + "1")
    attach(link, sink, "data", prefix + "2")
    nodes["source"].addService(pg.Execute(shell="sh",
        command="sudo ip route replace %s0/30 via 10.237.0.2" % prefix))
    nodes[sink].addService(pg.Execute(shell="sh",
        command="sudo ip route replace 10.237.0.0/30 via %s1" % prefix))

context.printRequestRSpec(request)
