function callDotNet(message) {
    window.external.sendMessage(message);
}

var isConnectedToRoom = false

function connectToRoom(roomID) {
    callDotNet("connectRoom " + roomID)
    isConnectedToRoom = true
}

function disconnectRoom() {
    callDotNet("disconnectRoom")
    isConnectedToRoom = false
}

window.external.receiveMessage = (message) => {
    alert(message)
}

var connectRoomButton = document.querySelector("#connect-room")
var disconnectRoomButton = document.querySelector("#disconnect-room")
var roomIDTextbox = document.querySelector("#room-id")

function updateRoomButtonsState() {
    disconnectRoomButton.disabled = !isConnectedToRoom
    connectRoomButton.disabled = isConnectedToRoom
}

function connectRoomWithID() {
    connectToRoom(roomIDTextbox.value)
}