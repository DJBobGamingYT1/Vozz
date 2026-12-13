function callDotNet(message) {
    window.external.sendMessage(message);
}

var isConnectedToRoom = false
var connectedRoom = null

function connectToRoom(roomID, username) {
    callDotNet("connectRoom \"" + roomID + "\" \"" + username + "\"")
    isConnectedToRoom = true
    connectedRoom = roomID
}

function disconnectRoom() {
    callDotNet("disconnectRoom")
    isConnectedToRoom = false
    connectedRoom = null
}

window.external.receiveMessage = (message) => {
    var command = []
    
    var onString = false
    var commandParserOutput = ""

    for (let i = 0; i < message.length; i++) {
        var char = message[i]

        if (char == "\"") {
            onString = !onString

            if (onString == false) {
                command.push(commandParserOutput)
                commandParserOutput = ""
            }

            continue
        }

        if (char != " " || onString == true) {
            commandParserOutput += char
        }
    }

    var commandName = command[0]
    var commandArgs = command.slice(1)

    if (commandName == "disconnected") {
        isConnectedToRoom = false
        connectedRoom = null
        updateRoomStatus()
        alert(commandArgs[0])
    }

    if (commandName == "chatMessageAppeared") {
        addChatMessage(commandArgs[0], commandArgs[1], commandArgs[2])
    }
}

var connectRoomButton = document.querySelector("#connect-room")
var disconnectRoomButton = document.querySelector("#disconnect-room")
var roomIDTextbox = document.querySelector("#room-id")
var usernameTextbox = document.querySelector("#username")
var currentRoomStatusText = document.querySelector("#current-room-status")

var chatMessages = document.querySelector("#messagesList")
var chatbox = document.querySelector("#chatbox")
var sendMessageButton = document.querySelector("#send-message")


function addChatMessage(room, sender, text) {
    const li = document.createElement("li");
    li.className = "message";

    const username = document.createElement("span");
    username.className = "username";
    username.textContent = sender;

    const messageText = document.createElement("span");
    messageText.className = "messageText";
    messageText.textContent = text;

    li.append(username, messageText);
    chatMessages.appendChild(li);
}


function updateRoomStatus() {
    disconnectRoomButton.disabled = !isConnectedToRoom
    connectRoomButton.disabled = isConnectedToRoom
    sendMessageButton.disabled = !isConnectedToRoom

    chatbox.disabled = !isConnectedToRoom
    roomIDTextbox.disabled = isConnectedToRoom
    usernameTextbox.disabled = isConnectedToRoom

    if (isConnectedToRoom) {
        currentRoomStatusText.textContent = "Connected Successfully To Room: " + connectedRoom + " as " + usernameTextbox.value
    } else {
        currentRoomStatusText.textContent = "Disconnected From Current Room"
    }
}

function connectRoomButtonPressed() {
    connectToRoom(roomIDTextbox.value, usernameTextbox.value)
    chatMessages.innerHTML = ""
    updateRoomStatus()
}

function disconnectRoomButtonPressed() {
    disconnectRoom()
    updateRoomStatus()
}

function sendMessageButtonPressed() {
    console.log(chatbox.value)
    callDotNet(`sendMessage \"${chatbox.value}\"`)
}

connectRoomButton.addEventListener("click", connectRoomButtonPressed)
disconnectRoomButton.addEventListener("click", disconnectRoomButtonPressed)
sendMessageButton.addEventListener("click", sendMessageButtonPressed)