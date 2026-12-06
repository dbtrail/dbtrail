// Package myloader loads what `bintrail reconstruct --output-format mydumper`
// writes with the real myloader, in each of the ways the docs give, against a
// real MySQL (#3545). Its tests carry the integration build tag and need
// myloader on PATH: CI installs it with mydumper in the shard that runs this
// package and sets BINTRAIL_REQUIRE_MYDUMPER=1 there, so a missing binary
// fails instead of skipping.
package myloader
