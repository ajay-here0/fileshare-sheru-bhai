const HIGH_WATER = 8 * 1024 * 1024;
const LOW_WATER = 2 * 1024 * 1024;

export class PeerSession extends EventTarget {
  constructor({ peerId, sendSignal }) {
    super();
    this.peerId = peerId;
    this.sendSignal = sendSignal;
    this.pc = new RTCPeerConnection({ iceServers: [] }); // Local LAN candidates only
    this.channel = null;

    this.pc.onicecandidate = (e) => {
      if (e.candidate) this.sendSignal(this.peerId, { kind: 'ice', candidate: e.candidate.toJSON() });
    };
    this.pc.ondatachannel = (e) => this._attachChannel(e.channel);
  }

  async createOfferAndChannel() {
    this._attachChannel(this.pc.createDataChannel('sheru-data', { ordered: false }));
    const offer = await this.pc.createOffer();
    await this.pc.setLocalDescription(offer);
    this.sendSignal(this.peerId, { kind: 'offer', sdp: offer });
  }

  async handleSignal(payload) {
    if (payload.kind === 'offer') {
      await this.pc.setRemoteDescription(new RTCSessionDescription(payload.sdp));
      const answer = await this.pc.createAnswer();
      await this.pc.setLocalDescription(answer);
      this.sendSignal(this.peerId, { kind: 'answer', sdp: answer });
    } else if (payload.kind === 'answer') {
      await this.pc.setRemoteDescription(new RTCSessionDescription(payload.sdp));
    } else if (payload.kind === 'ice' && payload.candidate) {
      await this.pc.addIceCandidate(new RTCIceCandidate(payload.candidate)).catch(() => {});
    }
  }

  _attachChannel(ch) {
    this.channel = ch;
    ch.binaryType = 'arraybuffer';
    ch.bufferedAmountLowThreshold = LOW_WATER;
    ch.onopen = () => this.dispatchEvent(new CustomEvent('open'));
    ch.onbufferedamountlow = () => this.dispatchEvent(new CustomEvent('buffer-low'));
    ch.onmessage = (e) => {
      if (typeof e.data === 'string') {
        try { this.dispatchEvent(new CustomEvent('control', { detail: JSON.parse(e.data) })); } catch {}
      } else if (e.data instanceof ArrayBuffer) {
        this.dispatchEvent(new CustomEvent('binary', { detail: e.data }));
      }
    };
  }

  canSendBinary() {
    return this.channel?.readyState === 'open' && this.channel.bufferedAmount < HIGH_WATER;
  }
  sendBinary(buf) { this.channel.send(buf); }
  sendControl(obj) { if (this.channel?.readyState === 'open') this.channel.send(JSON.stringify(obj)); }
  close() { try { this.channel?.close(); this.pc.close(); } catch {} }
}