// Sends `byteCount` bytes, each its index modulo 251, from stream 1 to stream 1 on
// 127.0.0.1:`port`. Prints the port it sends from. Then, once all is acked, the size its packets have
// grown to, how many it sent again, and how often it timed out waiting for an ack.
const UDX = require('udx-native')

const [port, byteCount] = process.argv.slice(2).map(Number)
const udx = new UDX()
const socket = udx.createSocket()
socket.bind(0, '127.0.0.1')
console.log(socket.address().port)

const stream = udx.createStream(1)
stream.on('error', (error) => {
  console.error(error)
  process.exit(1)
})
stream.connect(socket, 1, port, '127.0.0.1')
stream.write(Buffer.from(Array.from({ length: byteCount }, (_, index) => index % 251)))
stream.flush().then(() => {
  for (const number of [stream.mtu, stream.retransmits, stream.rtoCount]) console.log(number)
})
