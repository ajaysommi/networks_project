import sys
import os
import time
import socket
import threading
import random
import messages
from logger import Logger
from file_manager import FileManager

# remove if bitfield stuff is removed from init
import math

def loadConfig(filepath="Common.cfg"):
    config = {}
    # Python file notation: https://www.geeksforgeeks.org/python/how-to-read-from-a-file-in-python/
    with open(filepath, "r") as f:
        # added check for trailing whitespace or empty lines to avoid ValueError on split()
        for line in f:
            if not line.strip():
                continue
            pairs = line.strip().split()
            if len(pairs) == 2:
                key, val = pairs
                # Val's are strings. Must specify int elsewhere
                config[key] = val
            else:
                print(f"Error: Invalid configuration info on Common.cfg")
                return "-1"
    return config

def loadPeerInfo(selfID, filepath="PeerInfo.cfg"):
    peers = {}
    selfInfo = {}
    with open(filepath, "r") as f:
        for line in f:
            # added check for trailing whitespace or empty lines to avoid ValueError on split()
            if not line.strip():
                continue
            peerInfo = line.strip().split()
            if len(peerInfo) == 4:
                loadPeerID = int(peerInfo[0])
                peers[loadPeerID] = {"hostname": peerInfo[1], "port": int(peerInfo[2]), "hasFile": int(peerInfo[3])}
                if loadPeerID == selfID:
                    selfInfo = peers[loadPeerID]
            else:
                print(f"Error: Invalid peer info on PeerInfo.cfg")
                return "-1", "-1"
    return selfInfo, peers

class PeerProcess:
    def __init__(self, peerID):
        self.peerID = peerID
        self.commonConfig = loadConfig()
        self.selfInfo, self.peerInfo = loadPeerInfo(peerID)

        if not self.selfInfo or self.commonConfig == "-1" or self.selfInfo == "-1":
            print(f"Error: Failed to load configuration files")
            sys.exit(1)
        
        self.logger = Logger(self.peerID)
        
        # using FileManager to handle file operations and bitfield management
        self.fileSize = int(self.commonConfig["FileSize"])
        self.pieceSize = int(self.commonConfig["PieceSize"])
        self.fileName = self.commonConfig["FileName"]
        self.pieceCount = math.ceil(self.fileSize / self.pieceSize)

        self.fileManager = FileManager(
            peer_id = self.peerID,
            filename = self.fileName,
            file_size = self.fileSize,
            piece_size = self.pieceSize,
            has_complete_file = (self.selfInfo["hasFile"] == 1),
        )
        self.directory = self.fileManager.peer_dir

        # bitfield setup
        numBytes = math.ceil(self.pieceCount / 8)
        self.bitfield = bytearray(numBytes)

        # Ref: set a bit in a bytearray: #2, https://www.geeksforgeeks.org/python/bitwise-algorithm-in-python/
        if self.selfInfo["hasFile"] == 1:
            for i in range(self.pieceCount):
                byteIndex = i // 8
                bitIndex = 7 - (i % 8) #left to right start w/ higher bits
                self.bitfield[byteIndex] |= (1 << bitIndex)

        # synchronization & lifecycle controls
        self.stateLock = threading.RLock()
        self.shutdownEvent = threading.Event()
        self.serverSocket = None
        self.hasLoggedComplete = (self.selfInfo["hasFile"] == 1)

        # peer tracking
        self.neighborBitfields = {}
        self.interestedInNeighbor = {} # true if we want pieces from peerID
        self.neighborInterestedInMe = {} # true if peerID wants pieces from us
        self.neighborSockets = {}
        self.socketLocks = {} # per-socket send lock to prevent byte interleaving
        self.chokedByNeighbor = {} # starts true until neighbor unchokes us
        self.requestedPieces = {} # peerID -> pieceIndex currently requested from that peer

        # TODO: add choking/unchoking state (preferredNeighbors, optimisticNeighbor, bytesDownloadedFromPeer)
        # and start periodic timers for UnchokingInterval (p) and OptimisticUnchokingInterval (m)

        # TCP client/socket connections
        self.startListener()
        self.connectPrevPeers()
    
    def sendMessage(self, targetPeerID, message):
        # grab socket and lock atomically, then release stateLock before network I/O
        with self.stateLock:
            sock = self.neighborSockets.get(targetPeerID)
            sockLock = self.socketLocks.get(targetPeerID)

        if sock is None or sockLock is None:
            if not self.shutdownEvent.is_set():
                print(f"Error: Cannot send message to peer {targetPeerID}, no socket connection.")
            return False

        with sockLock:
            try:
                sock.sendall(message)
                return True
            except Exception as e:
                if not self.shutdownEvent.is_set():
                    print(f"Error sending message to peer {targetPeerID}: {e}")
                return False

    # only check bits 0..(pieceCount - 1) because trailing spare bits in the final byte are 0-padded.
    def hasAllPieces(self, bitfield):
        if bitfield is None:
            return False

        for i in range(self.pieceCount):
            byteIndex = i // 8
            bitIndex = 7 - (i % 8)

            if byteIndex >= len(bitfield):
                return False

            if not ((bitfield[byteIndex] >> bitIndex) & 1):
                return False
        return True

    def run(self):
        try:
            while not self.isFinished():
                time.sleep(1)
            # grace period so final 'have' / 'not interested' messages flush cleanly
            time.sleep(2)
        except KeyboardInterrupt:
            pass
        except Exception as e:
            print(f"Error running PeerProcess, {e}")
            return
        finally:
            self.shutdown()

    def evaluateInterest(self, evalPeerID):
        if evalPeerID not in self.neighborBitfields:
            return False

        neighborField = self.neighborBitfields[evalPeerID]

        # check each bit in bitfield to see if neighbor has something we don't
        for i in range(self.pieceCount):
            byteIndex = i // 8
            bitIndex = 7 - (i % 8)

            # check for index limit
            if byteIndex >= len(neighborField) or byteIndex >= len(self.bitfield):
                continue

            # check who has each bit
            neighborByte = (neighborField[byteIndex] >> bitIndex) & 1
            selfByte = (self.bitfield[byteIndex] >> bitIndex) & 1

            # if we don't have a bit but the neighbor does, record them
            if neighborByte and not selfByte:
                return True
        return False

    def registerNeighbor(self, neighborID, sock):
        with self.stateLock:
            self.neighborSockets[neighborID] = sock
            self.socketLocks[neighborID] = threading.Lock()
            self.chokedByNeighbor[neighborID] = True
            self.interestedInNeighbor.setdefault(neighborID, False)
            self.neighborInterestedInMe.setdefault(neighborID, False)
            if neighborID not in self.neighborBitfields:
                numBytes = math.ceil(self.pieceCount / 8)
                self.neighborBitfields[neighborID] = bytearray(numBytes)

    def startListener(self):
        # Chapter 3 (Page 194) Recommends threading for socket connections.
        # tldr, Use 1 process, create a new thread with a new connection socket for each client connection
        def listenerThread():
            # Uses textbook example on page 156, and geeks-for-geeks for python translation
            # https://www.geeksforgeeks.org/python/socket-programming-multi-threading-python/
            mySocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            mySocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            mySocket.bind((self.selfInfo["hostname"], self.selfInfo["port"]))
            mySocket.listen()
            self.serverSocket = mySocket

            while not self.shutdownEvent.is_set():
                try:
                    clientSocket, address = mySocket.accept()
                    threading.Thread(target=self.incomingConnection, args=(clientSocket,), daemon=True).start()
                except Exception as e:
                    if self.shutdownEvent.is_set():
                        break
                    print(f"Error accepting incoming connection: {e}")

        # starts a new thread for each client. Use _threat built-in feature
        threading.Thread(target=listenerThread, daemon=True).start()

    def incomingConnection(self, clientSocket):
        try:
            # The length of the handshake message is 32 bytes.
            rawHandshakeBytes = messages.recv_exact(clientSocket, 32)
            if rawHandshakeBytes is None or len(rawHandshakeBytes) != 32:
                clientSocket.close()
                return 
            
            recvPeerID = messages.parse_handshake_message(rawHandshakeBytes)

            if recvPeerID is None:
                clientSocket.close()
                return

            self.logger.log_connection_received(recvPeerID)
            self.registerNeighbor(recvPeerID, clientSocket)

            self.sendMessage(recvPeerID, messages.create_handshake_message(self.peerID))

            with self.stateLock:
                hasAnyPieces = any(self.bitfield)
                bfBytes = bytes(self.bitfield)
            if hasAnyPieces:
                self.sendMessage(recvPeerID, messages.create_bitfield_message(bfBytes))

            threading.Thread(target=self.messageExchange, args=(recvPeerID, clientSocket), daemon=True).start()   
        except Exception as e:
            print(f"Error handling an incoming connection: {e}")
            clientSocket.close()

    def connectPrevPeers(self):
        # Check the list of active peers. If existed beforehand, make a connection
        for activePeerID, info in self.peerInfo.items():
            if activePeerID < self.peerID:
                # TODO: optional, but add a max-retry limit or timeout in case an earlier peer never starts
                while not self.shutdownEvent.is_set():
                    mySocket = None
                    try:
                        mySocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                        mySocket.connect((info["hostname"], info["port"]))

                        # The length of the handshake message is 32 bytes.
                        mySocket.sendall(messages.create_handshake_message(self.peerID))
                        recvHandshakeBytes = messages.recv_exact(mySocket, 32)
                        if recvHandshakeBytes is None or len(recvHandshakeBytes) != 32:
                            mySocket.close()
                            time.sleep(1)
                            continue

                        recvPeerID = messages.parse_handshake_message(recvHandshakeBytes)

                        # sanity check: correct peerID, don't send incorrect info to client
                        if recvPeerID is None or recvPeerID != activePeerID:
                            mySocket.close()
                            break

                        self.logger.log_connection_made(activePeerID)
                        self.registerNeighbor(activePeerID, mySocket)

                        with self.stateLock:
                            hasAnyPieces = any(self.bitfield)
                            bfBytes = bytes(self.bitfield)
                        if hasAnyPieces:
                            self.sendMessage(activePeerID, messages.create_bitfield_message(bfBytes))

                        threading.Thread(target=self.messageExchange, args=(activePeerID, mySocket), daemon=True).start()
                        break
                    except socket.error:
                        if mySocket is not None:
                            mySocket.close()
                        time.sleep(1)
                    except Exception as e:
                        if mySocket is not None:
                            mySocket.close()
                        print(f"Error connecting to peer {activePeerID}, {e}")
                        break

    # Helper function to select a random piece to request
    def requestMissingPiece(self, neighborID):
        if neighborID not in self.neighborBitfields:
            return None

        neighborField = self.neighborBitfields[neighborID]
        inFlight = set(self.requestedPieces.values())
        available = []

        for i in range(self.pieceCount):
            byteIndex = i // 8
            bitIndex = 7 - (i % 8)

            if byteIndex >= len(neighborField) or byteIndex >= len(self.bitfield):
                continue

            neighborByte = (neighborField[byteIndex] >> bitIndex) & 1
            selfByte = (self.bitfield[byteIndex] >> bitIndex) & 1
            # piece neighbor has, we don't have, and hasn't been requested from another neighbor
            if neighborByte and not selfByte and i not in inFlight:
                available.append(i)

        if not available:
                return None
        return random.choice(available)

    def updateHave(self, pieceIndex):
        msg = messages.create_have_message(pieceIndex)
        with self.stateLock:
            targets = list(self.neighborSockets.keys())

        for loopID in targets:
            self.sendMessage(loopID, msg)

    def updateInterestAfterPiece(self):
        notInterestedTargets = []
        with self.stateLock:
            for neighborID in list(self.neighborSockets.keys()):
                if self.interestedInNeighbor.get(neighborID, False) and not self.evaluateInterest(neighborID):
                    self.interestedInNeighbor[neighborID] = False
                    notInterestedTargets.append(neighborID)

        msg = messages.create_not_interested_message()
        for neighborID in notInterestedTargets:
            self.sendMessage(neighborID, msg)


    def messageExchange(self, peerID, clientSocket):
        try:
            while not self.shutdownEvent.is_set():
                msgType, payload = messages.read_message(clientSocket)
                if msgType is None and payload is None:
                    # connection closed by peer
                    break
                
                match msgType:
                    case messages.Choke:
                        self.logger.log_choking(peerID)
                        with self.stateLock:
                            self.chokedByNeighbor[peerID] = True
                            # Spec: handle being choked before a requested piece arrives
                            self.requestedPieces.pop(peerID, None)

                    case messages.Unchoke:
                        self.logger.log_unchoking(peerID)
                        nextPiece = None
                        with self.stateLock:
                            self.chokedByNeighbor[peerID] = False
                            if peerID not in self.requestedPieces and not self.fileManager.is_complete():
                                nextPiece = self.requestMissingPiece(peerID)
                                if nextPiece is not None:
                                    self.requestedPieces[peerID] = nextPiece

                        if nextPiece is not None:
                            self.sendMessage(peerID, messages.create_request_message(nextPiece))

                    case messages.Interested:
                        self.logger.log_interested_message(peerID)
                        with self.stateLock:
                            self.neighborInterestedInMe[peerID] = True

                        # TODO temporary unchoke for testing until choking intervals are plugged in
                        self.sendMessage(peerID, messages.create_unchoke_message())

                    case messages.NotInterested:
                        self.logger.log_not_interested_message(peerID)
                        with self.stateLock:
                            self.neighborInterestedInMe[peerID] = False

                    case messages.Have:
                        if len(payload) < 4:
                            continue
                        pieceIndex = int.from_bytes(payload[:4], 'big')
                        self.logger.log_have_message(peerID, pieceIndex)

                        interestMsg = None
                        nextPiece = None
                        with self.stateLock:
                            if peerID not in self.neighborBitfields:
                                numBytes = math.ceil(self.pieceCount / 8)
                                self.neighborBitfields[peerID] = bytearray(numBytes)

                            byteIndex = pieceIndex // 8
                            bitIndex = 7 - (pieceIndex % 8)
                            self.neighborBitfields[peerID][byteIndex] |= (1 << bitIndex)

                            wasInterested = self.interestedInNeighbor.get(peerID, False)
                            nowInterested = self.evaluateInterest(peerID)

                            if nowInterested and not wasInterested:
                                self.interestedInNeighbor[peerID] = True
                                interestMsg = messages.create_interested_message()
                            elif not nowInterested and wasInterested:
                                self.interestedInNeighbor[peerID] = False
                                interestMsg = messages.create_not_interested_message()

                            # If already unchoked with nothing in flight, request immediately
                            if (
                                nowInterested
                                and not self.chokedByNeighbor.get(peerID, True)
                                and peerID not in self.requestedPieces
                            ):
                                nextPiece = self.requestMissingPiece(peerID)
                                if nextPiece is not None:
                                    self.requestedPieces[peerID] = nextPiece

                        if interestMsg is not None:
                            self.sendMessage(peerID, interestMsg)
                        if nextPiece is not None:
                            self.sendMessage(peerID, messages.create_request_message(nextPiece))

                    case messages.Bitfield:
                        interestMsg = None
                        with self.stateLock:
                            self.neighborBitfields[peerID] = bytearray(payload)
                            if self.evaluateInterest(peerID):
                                self.interestedInNeighbor[peerID] = True
                                interestMsg = messages.create_interested_message()
                            else:
                                self.interestedInNeighbor[peerID] = False
                                interestMsg = messages.create_not_interested_message()

                        if interestMsg is not None:
                            self.sendMessage(peerID, interestMsg)

                    case messages.Request:
                        if len(payload) < 4:
                            continue
                        # TODO: enforce choking, only send piece if peerID is currently in preferredNeighbors or == optimisticNeighbor
                        index = int.from_bytes(payload[:4], 'big')
                        content = self.fileManager.read_piece(index)
                        if content is not None:
                            self.sendMessage(peerID, messages.create_piece_message(index, content))

                    case messages.Piece:
                        if len(payload) < 4:
                            continue

                        pieceIndex = int.from_bytes(payload[:4], 'big')
                        pieceContent = payload[4:]

                        try:
                            written = self.fileManager.write_piece(pieceIndex, pieceContent)
                        except (ValueError, IndexError) as e:
                            print(f"Error writing piece {pieceIndex} from peer {peerID}: {e}")
                            with self.stateLock:
                                if self.requestedPieces.get(peerID) == pieceIndex:
                                    del self.requestedPieces[peerID]
                            continue

                        justCompleted = False
                        numPieces = self.fileManager.get_count_owned_pieces()

                        with self.stateLock:
                            if self.requestedPieces.get(peerID) == pieceIndex:
                                del self.requestedPieces[peerID]

                            if written:
                                # TODO: add len(pieceContent) to bytesDownloadedFromPeer[peerID] to track download rates per unchoking interval
                                byteIndex = pieceIndex // 8
                                bitIndex = 7 - (pieceIndex % 8)
                                self.bitfield[byteIndex] |= (1 << bitIndex)

                                if self.fileManager.is_complete() and not self.hasLoggedComplete:
                                    self.hasLoggedComplete = True
                                    justCompleted = True

                        if written:
                            self.logger.log_downloading_piece(peerID, pieceIndex, numPieces)
                            self.updateHave(pieceIndex)
                            self.updateInterestAfterPiece()
                            if justCompleted:
                                self.logger.log_completed_download()

                        # Request next piece if still unchoked and file is incomplete
                        if not self.fileManager.is_complete():
                            nextPiece = None
                            with self.stateLock:
                                if not self.chokedByNeighbor.get(peerID, True):
                                    nextPiece = self.requestMissingPiece(peerID)
                                    if nextPiece is not None:
                                        self.requestedPieces[peerID] = nextPiece

                            if nextPiece is not None:
                                self.sendMessage(peerID, messages.create_request_message(nextPiece))
        except Exception as e:
            if not self.shutdownEvent.is_set():
                print(f"Warning, error in message exchange, peerID: {peerID}, clientSocket: {clientSocket}, exception: {e}")
        finally:
            with self.stateLock:
                self.neighborSockets.pop(peerID, None)
                self.socketLocks.pop(peerID, None)
                self.interestedInNeighbor.pop(peerID, None)
                self.neighborInterestedInMe.pop(peerID, None)
                self.chokedByNeighbor.pop(peerID, None)
                self.requestedPieces.pop(peerID, None)
                # keep self.neighborBitfields[peerID] even after disconnect.
                # if a peer finishes downloading and closes first, we still need its completed
                # bitfield here so isFinished() knows every peer in PeerInfo.cfg has the file.
            try:
                clientSocket.close()
            except Exception:
                pass
        return

    def isFinished(self):
        if not self.fileManager.is_complete():
            return False

        with self.stateLock:
            for otherPeerID in self.peerInfo:
                if otherPeerID == self.peerID:
                    continue
                if not self.hasAllPieces(self.neighborBitfields.get(otherPeerID)):
                    return False
        return True

    def shutdown(self):
        if self.shutdownEvent.is_set():
            return
        self.shutdownEvent.set()
        # TODO: stop/cancel choking and optimistic unchoking interval timers here once implemented

        # close listening socket to unblock accept()
        if self.serverSocket is not None:
            try:
                self.serverSocket.close()
            except Exception as e:
                print(f"Error closing server socket: {e}")
                pass

        with self.stateLock:
            socketsToClose = list(self.neighborSockets.values())
            self.neighborSockets.clear()
            self.socketLocks.clear()

        for sock in socketsToClose:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                sock.close()
            except Exception:
                pass

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(f"Incorrect amount of args to use peerProcess")
        sys.exit(1)

    peerID = int(sys.argv[1])
    process = PeerProcess(peerID)
    process.run() # stop first process from closing immediately
