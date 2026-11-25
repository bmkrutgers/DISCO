"""One source, one IPv4 router, and 16 receivers on a single Emulab cluster.

The source sends to 10.237.N.2 for sink-N (N = 1 through 16). Each
receiver has its own router-facing link so its delay can be set separately.
After startup, run "ping -c 3 10.237.16.2" on the source to test the path.
"""
import geni.portal as portal
import geni.rspec.pg as pg
import geni.rspec.igext


context = portal.Context()
context.defineParameter("bare_metal_receivers", "Use a dedicated PC for each receiver",
                        portal.ParameterType.BOOLEAN, False)
settings = context.bindParameters()
request = context.makeRequestRSpec()
receiver_count = 16
netmask = "255.255.255.252"


def experiment_node(name, virtual=False):
    if virtual:
        node = request.XenVM(name)
        node.cores = 1
        node.ram = 2048
    else:
        node = request.RawPC(name)
    node.disk_image = "urn:publicid:IDN+emulab.net+image+emulab-ops//UBUNTU22-64-STD"
    node.Site("DISCO")
    return node


def attach(link, node, name, address):
    interface = node.addInterface(name)
    interface.addAddress(pg.IPv4Address(address, netmask))
    link.addInterface(interface)


def data_link(name):
    link = request.Link(name)
    # Multiplex experiment VLANs on physical NICs. Each branch stays isolated.
    link.vlan_tagging = True
    link.link_multiplexing = True
    link.best_effort = True
    return link


source = experiment_node("source")
router = experiment_node("router-2")
uplink = data_link("source-router")
attach(uplink, source, "data", "10.237.0.1")
attach(uplink, router, "ingress", "10.237.0.2")
router.addService(pg.Execute(shell="sh", command="sudo sysctl -w net.ipv4.ip_forward=1"))

source_routes = []
for number in range(1, receiver_count + 1):
    sink = experiment_node("sink-%d" % number, virtual=not settings.bare_metal_receivers)
    branch = data_link("router-sink-%d" % number)
    subnet = "10.237.%d" % number
    attach(branch, router, "out%d" % number, subnet + ".1")
    attach(branch, sink, "data", subnet + ".2")
    source_routes.append("sudo ip route replace %s.0/30 via 10.237.0.2" % subnet)
    sink.addService(pg.Execute(
        shell="sh", command="sudo ip route replace 10.237.0.0/30 via %s.1" % subnet))

source.addService(pg.Execute(shell="sh", command=" && ".join(source_routes)))
context.printRequestRSpec(request)
