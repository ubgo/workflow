// Package lives holds random lives of an order that is paid, shipped and given
// back: real flows run over a journal, whose tries lose their replies and whose
// operator resets them. The model of the provider knows what really happened, so
// a life finds a charge made twice, a refund never sent and a refusal with no way
// on. The repository's tests run them over each of its stores; a seed names a
// life, so a life that fails can be lived again.
package lives
