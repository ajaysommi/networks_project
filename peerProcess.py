import sys
import os
import time
import socket
import threading # to prevent duplicate requests
from _thread import start_new_thread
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
        for line in f:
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
        # setup peer and read config files
        self.peerID = peerID
        self.commonConfig = loadConfig()
        self.selfInfo, self.peerInfo = loadPeerInfo(peerID)

        # Error return on loading either config file. Print statement will clarify which/why
        if not self.selfInfo or self.commonConfig == "-1" or self.selfInfo == -1:
            sys.exit(1)

        # Use peerLogger class to init log file and log messages
        self.logger = Logger(self.peerID)

        # Make subdirectory for peer
        self.directory = f"peer_{peerID}"
        os.makedirs(self.directory, exist_ok=True)

        # Bitfield Setup
        self.fileSize = int(self.commonConfig["FileSize"])
        self.pieceSize = int(self.commonConfig["PieceSize"])
        self.pieceCount = math.ceil(self.fileSize / self.pieceSize)

        self.fileManager = FileManager(
            peer_id=self.peerID,
            filename=self.commonConfig["FileName"],
            file_size=self.fileSize, # added additional parameters to FileManager to support Piece and Request
            piece_size=self.pieceSize,
            has_complete_file=bool(self.selfInfo["hasFile"])
        )

        numBytes = math.ceil(self.pieceCount / 8)
        self.bitfield = bytearray(numBytes)

        # Ref: set a bit in a bytearray: #2, https://www.geeksforgeeks.org/python/bitwise-algorithm-in-python/
        if self.selfInfo["hasFile"] == 1:
            for i in range(self.pieceCount):
                byteIndex = i // 8
                bitIndex = 7 - (i % 8) #left to right start w/ higher bits
                self.bitfield[byteIndex] |= (1 << bitIndex)

        # parameters for choking/unchoking neighbors
        self.k = int(self.commonConfig["NumberOfPreferredNeighbors"])
        self.unchokingInterval = int(self.commonConfig["UnchokingInterval"])
        self.optimisticInterval = int(self.commonConfig["OptimisticUnchokingInterval"])
        self.stateLock = threading.Lock()
        self.sendLock = threading.Lock()
        self.pieceLock = threading.Lock()

        # track peer activity
        self.neighborBitfields = {}
        self.peerInterested = {}
        self.imInterested = {}
        self.neighborSockets = {}
        self.preferredNeighbors = []
        self.bytesDownloadedFromNeighbor = {}
        self.neighborsChoked = {}
        self.optimisticUnchokedPeer = None
        self.chokedByNeighbor = {}
        self.requestPieces = {}
        self.requestLock = threading.Lock() # added for the threading locks used.

        # TCP client/socket connections
        self.startListener()
        self.connectPrevPeers()

    # Function that starts the timers for keeping track of choking/unchoking
    def startTimers(self):
        def preferredNeighborSelection():
            while not self.isFinished():
                time.sleep(self.unchokingInterval)
                if self.isFinished():
                    break
                self.handlePreferredNeighbors(self.k)

        def optimisticTimeLoop():
            while not self.isFinished():
                time.sleep(self.optimisticInterval)
                if self.isFinished():
                    break
                self.handleOptimisticallyUnchoked()

        # Use threading to keep track of timers (https://docs.python.org/3/library/threading.html)
        start_new_thread(preferredNeighborSelection, ())
        start_new_thread(optimisticTimeLoop, ())

    def run(self):
        try:
            # Start relevant timers
            self.startTimers()
            while not self.isFinished():
                time.sleep(1)
        except Exception as e:
            print(f"Error running PeerProcess, {e}")
            return

    def isFinished(self):
        # check if self is complete
        if not self.fileManager.is_complete():
            return False

        # iterate to check if every other peer is complete
        for pid in self.peerInfo:
            if pid == self.peerID:
                continue

            bitf = self.neighborBitfields.get(pid)
            # check for the complete "1" for every peer
            if bitf is None or sum(bin(b).count("1") for b in bitf) < self.pieceCount:
                return False

        # everyone is complete
        return True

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

    def updateInterest(self, pid):
        sock = self.neighborSockets.get(pid)
        if sock is None:
            return
        if self.evaluateInterest(pid):
            if not self.imInterested.get(pid, False):
                # status change, send interest
                self.imInterested[pid] = True
                self.send(sock, messages.create_interested_message())
        elif self.imInterested.get(pid, False):
            # status change, send disinterest
            self.imInterested[pid] = False
            self.send(sock, messages.create_not_interested_message())

    def startListener(self):
        # Chapter 3 (Page 194) Recommends threading for socket connections.
        # tldr, Use 1 process, create a new thread with a new connection socket for each client connection
        def listenerThread():
            # Uses textbook example on page 156, and geeks-for-geeks for python translation
            # https://www.geeksforgeeks.org/python/socket-programming-multi-threading-python/
            mySocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            mySocket.bind((self.selfInfo["hostname"], self.selfInfo["port"]))
            mySocket.listen()

            while True:
                clientSocket, address = mySocket.accept()
                start_new_thread(self.incomingConnection, (clientSocket,))

        # starts a new thread for each client. Use _threat built-in feature
        start_new_thread(listenerThread, ())

    def incomingConnection(self, clientSocket):
        try:
            # The length of the handshake message is 32 bytes.
            rawHandshakeBytes = clientSocket.recv(32)
            recvPeerID = messages.parse_handshake_message(rawHandshakeBytes)

            if recvPeerID is None:
                clientSocket.close()
                return

            self.logger.log_connection_received(recvPeerID)

            # sendall(bytes[, flags]) notation: https://docs.python.org/3/library/socket.html
            clientSocket.sendall(messages.create_handshake_message(self.peerID))

            # only send bitfield if exists. Cannot return/close, as need to continue message exchange
            if len(self.bitfield) != 0:
                clientSocket.sendall(messages.create_bitfield_message(bytes(self.bitfield)))

            self.neighborSockets[recvPeerID] = clientSocket

            # Set choking related variables to default values
            with self.stateLock:
                self.neighborSockets[recvPeerID] = clientSocket
                self.neighborsChoked[recvPeerID] = True 
                self.chokedByNeighbor[recvPeerID] = True
                self.bytesDownloadedFromNeighbor.setdefault(recvPeerID, 0)

            start_new_thread(self.messageExchange, (recvPeerID, clientSocket))
        except Exception as e:
            print(f"Error handling an incoming connection: {e}")
            clientSocket.close()

    def connectPrevPeers(self):
        # Check the list of active peers. If existed beforehand, make a connection
        for activePeerID, info in self.peerInfo.items():
            if activePeerID < self.peerID:
                while True:
                    try:
                        mySocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                        mySocket.connect((info["hostname"], info["port"]))

                        # The length of the handshake message is 32 bytes.
                        mySocket.sendall(messages.create_handshake_message(self.peerID))
                        recvHandshakeBytes = mySocket.recv(32)
                        recvPeerID = messages.parse_handshake_message(recvHandshakeBytes)

                        # sanity check: correct peerID, don't send incorrect info to client
                        if recvPeerID is None or recvPeerID != activePeerID:
                            mySocket.close()
                            break

                        self.logger.log_connection_made(activePeerID)

                        if len(self.bitfield) != 0:
                            mySocket.sendall(messages.create_bitfield_message(bytes(self.bitfield)))

                        self.neighborSockets[recvPeerID] = mySocket

                        # Set choking related variables to default values
                        with self.stateLock:
                            self.neighborSockets[recvPeerID] = mySocket
                            self.neighborsChoked[recvPeerID] = True 
                            self.chokedByNeighbor[recvPeerID] = True
                            self.bytesDownloadedFromNeighbor.setdefault(recvPeerID, 0)

                        start_new_thread(self.messageExchange, (activePeerID, mySocket))
                        break
                    except socket.error:
                        time.sleep(1)
                    except Exception as e:
                        print(f"Error connecting to peer {activePeerID}, {e}")

    # Helper function to select a random piece to request
    def requestMissingPiece(self, neighborID):
        #initially acquires lock before doing anything else
        self.requestLock.acquire()

        # beginning of try-catch block
        try:
            #tests each neighborid to check for contents returned
            if neighborID in self.requestPieces:
                return None

            if neighborID not in self.neighborBitfields:
                return None

            neighborField = self.neighborBitfields[neighborID]
            piecesAvailable = [] # initialize empty array for available pieces for the future

            # for loop for all pieces recieved to parse through each
            for pieceIndex in range(self.pieceCount):
                # individual bit/byte calculations for each of the items in the iteration
                byteIndex = pieceIndex // 8
                bitIndex = 7 - (pieceIndex % 8)

                if byteIndex >= len(neighborField): # IMPORTANT: this prevents error from occuring with out of bounds
                    continue

                # more byte calculations below
                selfByte = (self.bitfield[byteIndex] >> bitIndex) & 1
                neighborByte = (neighborField[byteIndex] >> bitIndex) & 1

                # base case that checks if this already requested or not
                alreadyRequested = False

                # loops through everything to check if the piece matches pieceindex, then the alreadyrequested sets
                # to true, indicating that there's a match.
                for requestedPiece in self.requestPieces.values():
                    if requestedPiece == pieceIndex:
                        alreadyRequested = True
                        break

                # adds the index to the available array
                if selfByte == 0 and neighborByte == 1 and not alreadyRequested:
                    piecesAvailable.append(pieceIndex)

            # exits out if nothing is available
            if len(piecesAvailable) == 0:
                return None

            #satisfies random selection strategy outlined in project document
            selectedPiece = random.choice(piecesAvailable)
            self.requestPieces[neighborID] = selectedPiece

            return selectedPiece

        finally:
            #threading releases lock for another use
            self.requestLock.release()

    def send(self, sock, msg):
        with self.sendLock:
            sock.sendall(msg)

    def updateHave(self, pieceIndex):
        msg = messages.create_have_message(pieceIndex)

        for loopID, loopSocket in list(self.neighborSockets.items()):
            try:
                self.send(loopSocket, msg)
            except Exception as e:
                print(f"Error sending 'have' to neighbor {loopID}, {e}")

    # This function is responsible for handling the choking/unchoking of neighbors
    # Will choke/unchoke neighbors and send messages when appropriate
    def handlePreferredNeighbors(self, k):
        with self.stateLock:
            # Get list of preferredNeighbors and store in temporary list
            tempPreferredNeighbors = self.generatePreferences(k)
            # Send unchoke messages to respective peers
            for selectedPeerID in tempPreferredNeighbors:
                # Only send unchoke message if peer was not already in preferred neighbors
                if self.neighborsChoked.get(selectedPeerID, True):
                    #Try sending unchoke message
                    try:
                        peerSocket = self.neighborSockets.get(selectedPeerID)
                        if peerSocket:
                            self.send(peerSocket, messages.create_unchoke_message())
                    except Exception as e:
                        print(f"Failed to get socket of Peer {selectedPeerID}: {e}")

                # Set peerID in neighborsChoked dict to be false
                self.neighborsChoked[selectedPeerID] = False

            # Send choke messages to respective peers
            for selectedPeerID in self.preferredNeighbors:
                # Only send choked message if peer was unselected as a preferred neighbor
                if selectedPeerID not in tempPreferredNeighbors and selectedPeerID != self.optimisticUnchokedPeer:
                    #Try sending choke message
                    try:
                        peerSocket = self.neighborSockets.get(selectedPeerID)
                        if peerSocket:
                            self.send(peerSocket, messages.create_choke_message())
                    except Exception as e:
                        print(f"Failed to get socket of Peer {selectedPeerID}: {e}")
                    # Set peerID in neighborsChoked dict to be true
                    self.neighborsChoked[selectedPeerID] = True

            # Set preferredNeighbors list to new preferred neighbors
            self.preferredNeighbors = tempPreferredNeighbors

            # Reset download speeds dictionary
            for peerID in list(self.bytesDownloadedFromNeighbor.keys()):
                self.bytesDownloadedFromNeighbor[peerID] = 0

        # Log changes
        self.logger.log_change_preferred_neighbor(list(self.preferredNeighbors))

    # Function that handles determining the optimistically unchoked neighbor
    def handleOptimisticallyUnchoked(self):
        with self.stateLock:
            # Put all candidates in a list, recall that candidates must be choked neighbors interested in our data
            candidates = [peerID for peerID, isInterested in self.peerInterested.items() if isInterested and self.neighborsChoked.get(peerID, True) and peerID in self.neighborSockets]
            # Return early if we can't find candidates
            if not candidates:
                return

            previousOptimalPeer = self.optimisticUnchokedPeer
            chosenPeer = random.choice(candidates)
            self.optimisticUnchokedPeer = chosenPeer
            self.neighborsChoked[chosenPeer] = False

            # Send unchoke message to new optimistic neighbor
            try:
                peerSocket = self.neighborSockets.get(chosenPeer)
                if peerSocket:
                    self.send(peerSocket, messages.create_unchoke_message())
            except Exception as e:
                print(f"Failed to get socket of Peer {chosenPeer}: {e}")

            # Send choke message to previous optimistic neighbor if it is no longer preferred
            if previousOptimalPeer is not None and previousOptimalPeer != chosenPeer and previousOptimalPeer not in self.preferredNeighbors:
                try:
                    peerSocket = self.neighborSockets.get(previousOptimalPeer)
                    if peerSocket:
                        self.send(peerSocket, messages.create_choke_message())
                except Exception as e:
                    print(f"Failed to get socket of Peer {previousOptimalPeer}: {e}")
                self.neighborsChoked[previousOptimalPeer] = True

            # Log change in optimistically unchoked neighbor
            self.logger.log_change_optimistic_unchoke(chosenPeer)

    # Helper Function that returns a list of the peerIDs of preferred neighbors
    def generatePreferences(self, k):
        # Create temporary list populated only with interested neighbors peerID
        neighborsInterested = [key for key, value in self.peerInterested.items() if value is True]

        # Check if k is less than number of peers interested, and return all neighbors if true
        if(len(neighborsInterested) < k):
            return neighborsInterested

        # Check if we have complete file, pick random neighbors if we do
        if(self.fileManager.is_complete()):
            return random.sample(list(neighborsInterested), k)

        # If we have uncomplete file, pick neighbors based on highest download rate
        preferredNeighbors = []
        # Create temporary dictionary with key: peerID, value: download rate, of interested neighbors only
        # All download speeds are sourced from self.bytesDownloadedFromNeighbor
        neighborsInterestedDownloadRate = {key: self.bytesDownloadedFromNeighbor.get(key, 0) for key in neighborsInterested}
        for i in range(0, k):
            # Find Neighbor with highest download rate
            bestDownloadRate = max(neighborsInterestedDownloadRate.values())
            bestDownloadNeighbors = [key for key, value in neighborsInterestedDownloadRate.items() if value == bestDownloadRate]
            # Randomly break potential ties in download rate
            keySelected = random.choice(bestDownloadNeighbors)
            preferredNeighbors.append(keySelected)
            # Remove selected neighbor from neighborsInterestedDownloadRate
            del neighborsInterestedDownloadRate[keySelected]
        return preferredNeighbors

    def messageExchange(self, peerID, clientSocket):
        try:
            while True:
                msgType, payload = messages.read_message(clientSocket)

                if msgType is None:
                    break

                match msgType:
                    case messages.Choke:
                        self.logger.log_choking(peerID)
                        self.chokedByNeighbor[peerID] = True

                        self.requestLock.acquire() # remove external locks

                        # try-catch block to release lock
                        try:
                            if peerID in self.requestPieces:
                                del self.requestPieces[peerID]

                        # releases lock in finally block
                        finally:
                            self.requestLock.release()

                    case messages.Unchoke:
                        self.logger.log_unchoking(peerID)
                        self.chokedByNeighbor[peerID] = False

                        piece = self.requestMissingPiece(peerID)
                        if piece is not None:
                            self.send(clientSocket, messages.create_request_message(piece))
                    case messages.Interested:
                        self.logger.log_interested_message(peerID)
                        self.peerInterested[peerID] = True

                    case messages.NotInterested:
                        self.logger.log_not_interested_message(peerID)
                        self.peerInterested[peerID] = False
                    case messages.Have:
                        pieceIndex = int.from_bytes(payload, 'big')
                        self.logger.log_have_message(peerID, pieceIndex)

                        if peerID not in self.neighborBitfields:
                            numBytes = math.ceil(self.pieceCount / 8)
                            self.neighborBitfields[peerID] = bytearray(numBytes)

                        # update what the neighbor has
                        byteIndex = pieceIndex // 8
                        bitIndex = 7 - (pieceIndex % 8) #left to right start w/ higher bits
                        self.neighborBitfields[peerID][byteIndex] |= (1 << bitIndex)

                        # check to update interest in neighbor
                        if self.evaluateInterest(peerID):
                            if not self.imInterested.get(peerID, False):
                                self.imInterested[peerID] = True
                                self.send(clientSocket, messages.create_interested_message())
                        else:
                            if self.imInterested.get(peerID, False):
                                self.imInterested[peerID] = False
                                self.send(clientSocket, messages.create_not_interested_message())

                        if not self.chokedByNeighbor.get(peerID, True):
                            req = self.requestMissingPiece(peerID)
                            if req is not None:
                                self.send(clientSocket, messages.create_request_message(req))


                    case messages.Bitfield:
                        self.neighborBitfields[peerID] = bytearray(payload)

                        if self.evaluateInterest(peerID):
                            self.imInterested[peerID] = True
                            self.send(clientSocket, messages.create_interested_message())
                        else:
                            self.imInterested[peerID] = False
                            self.send(clientSocket, messages.create_not_interested_message())

                    case messages.Request:
                        #skips past if the length is strictly not equal to, even if its less than.
                        if len(payload) != 4:
                            continue

                        # only serve unchoked neighbors
                        if self.neighborsChoked.get(peerID, True):
                            continue

                        pieceIndex = int.from_bytes(payload, 'big')

                        #try-catch block to test and check content variable to see what was received
                        try:
                            content = self.fileManager.read_piece(pieceIndex)

                            if content is not None:
                                pieceMessage = messages.create_piece_message(pieceIndex, content)
                                self.send(clientSocket, pieceMessage)

                        # exception message in exception handling
                        except Exception as e:
                            print("Something went wrong in the request method!")


                    case messages.Piece:
                        # checks if length is less than 4 to skip past. (different from request case)
                        if len(payload) < 4:
                            continue

                        # offset by 4 to capture actual message
                        pieceIndex = int.from_bytes(payload[:4], 'big')
                        content = payload[4:]

                        #beginning of try-catch block
                        try:
                            saved = self.fileManager.write_piece(pieceIndex, content)

                            if saved:
                                # operate within pieceLock, stops other threads from having incorrect piececount log
                                with self.pieceLock:
                                    #below performs all calculations for each byte/bit
                                    byteIndex = pieceIndex // 8
                                    bitIndex = 7 - (pieceIndex % 8)
                                    self.bitfield[byteIndex] |= (1 << bitIndex)

                                    num_pieces = self.fileManager.get_count_owned_pieces()
                                    self.logger.log_downloading_piece(peerID, pieceIndex, num_pieces)

                                    # instead of completion check, use pieceCount to check for correct log (newest piece)
                                    if num_pieces == self.pieceCount:
                                        self.logger.log_completed_download()

                                self.updateHave(pieceIndex) #updates whatever respective component there

                                # logic prior to pieceLock. had duplicate logging
                                #if self.fileManager.is_complete():
                                #    self.logger.log_completed_download()

                                # check if interest still exists after downloading a piece
                                for pid in list(self.neighborSockets.keys()):
                                    self.updateInterest(pid)

                            self.requestLock.acquire()

                            # try-catch to deal with the locks/threading components we introduced earlier
                            try:
                                if self.requestPieces.get(peerID) == pieceIndex:
                                    del self.requestPieces[peerID]

                            finally:
                                self.requestLock.release() #releases lock for future use


                            #sets nextpiece to the requestmissingpiece with the peerid as the paramter
                            if not self.chokedByNeighbor.get(peerID, True):
                                nextpiece = self.requestMissingPiece(peerID)

                                if nextpiece is not None:
                                    self.send(clientSocket, messages.create_request_message(nextpiece))

                        except (IndexError, ValueError, OSError) as e:
                            print(f"error processing!")
                        # Add payload length to dictionary tracking downloads
                        self.bytesDownloadedFromNeighbor[peerID] = self.bytesDownloadedFromNeighbor.get(peerID, 0) + len(payload)
                    case _:
                        print(f"Warning, message type not found, peerID: {peerID}, clientSocket: {clientSocket}")
                        pass
        except Exception as e:
            print(f"Warning, error in message exchange, peerID: {peerID}, clientSocket: {clientSocket}, exception: {e}")
        finally:
            self.requestLock.acquire()

            # try catch block to delete, if not releases lock for other uses
            try:
                if peerID in self.requestPieces:
                    del self.requestPieces[peerID]

            finally:
                self.requestLock.release()

            if peerID in self.neighborSockets:
                del self.neighborSockets[peerID]

            clientSocket.close()

        return

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(f"Incorrect amount of args to use peerProcess")
        sys.exit(1)

    peerID = int(sys.argv[1])
    process = PeerProcess(peerID)
    process.run() # stop first process from closing immediately

