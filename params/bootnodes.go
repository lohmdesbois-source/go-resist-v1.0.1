// Copyright 2015 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package params

import "github.com/ethereum/go-ethereum/common"

// Tes bootnodes à toi
var MainnetBootnodes = []string{
    // Ton bootnode Gresist
    "enode://1a8e75a66ccb9567f406ddbb0b8e0bee7fd6027d23a0fc928568709c621c64a5adf73695e300640d8bb51fe5e8e7edaa74b3a1779c4054a550237ede38db9b88@80.78.26.243:50505", 
}

// On vide les autres pour éviter les accidents
var RopstenBootnodes = []string{}
var SepoliaBootnodes = []string{}
var RinkebyBootnodes = []string{}
var GoerliBootnodes  = []string{}
var KilnBootnodes    = []string{}
var V5Bootnodes      = []string{}

const dnsPrefix = "" // On désactive le DNS discovery officiel

func KnownDNSNetwork(genesis common.Hash, protocol string) string {
    return "" // Pas de DNS discovery pour l'instant
}
