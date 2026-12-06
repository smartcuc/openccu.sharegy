#!/bin/tclsh
# OpenCCU / RaspberryMatic Native Tcl Localhost API Proxy for Sharegy WSS Client WebUI
# Proxies whitelisted API endpoints to the local sharegy-openccu daemon on 127.0.0.1:8789
# so the WebUI works directly over OpenCCU Port 80/443 without opening any firewall port!

set qs ""
if {[info exists env(QUERY_STRING)]} { set qs $env(QUERY_STRING) }

set ep ""
foreach pair [split $qs "&"] {
  set kv [split $pair "="]
  if {[lindex $kv 0] eq "ep"} {
    set ep [lindex $kv 1]
    break
  }
}

set allowed {status config discover test-ccu logs}
if {[lsearch -exact $allowed $ep] < 0} {
  puts "Status: 400 Bad Request"
  puts "Content-Type: application/json; charset=utf-8"
  puts "Cache-Control: no-store"
  puts ""
  puts "{\"error\":\"invalid endpoint\"}"
  exit 0
}

set method "GET"
if {[info exists env(REQUEST_METHOD)]} {
  set m [string toupper [string trim $env(REQUEST_METHOD)]]
  if {$m eq "POST" || $m eq "PUT"} { set method $m }
}

set url "http://127.0.0.1:8789/api/$ep"
set body ""
set tmpfile ""

if {$method eq "POST" || $method eq "PUT"} {
  set clen 0
  if {[info exists env(CONTENT_LENGTH)] && [string is integer -strict $env(CONTENT_LENGTH)]} {
    set clen $env(CONTENT_LENGTH)
  }
  if {$clen > 0 && $clen <= 2097152} {
    fconfigure stdin -translation binary
    set raw [read stdin $clen]
    set tmpfile "/tmp/sharegy_api_[pid].json"
    set fd [open $tmpfile w]
    fconfigure $fd -translation binary
    puts -nonewline $fd $raw
    close $fd
  }
}

set status_code "200"
set resp ""
if {[catch {
  if {$tmpfile ne ""} {
    set out [exec curl -sS -m 25 -w "\n%{http_code}" -X $method -H "Content-Type: application/json" --data-binary "@$tmpfile" $url]
  } else {
    set out [exec curl -sS -m 25 -w "\n%{http_code}" -X $method $url]
  }
  set idx [string last "\n" $out]
  if {$idx >= 0} {
    set resp [string range $out 0 [expr {$idx - 1}]]
    set status_code [string trim [string range $out [expr {$idx + 1}] end]]
  } else {
    set resp $out
  }
} err]} {
  set status_code "502"
  set safe_err [string map {"\"" "'" "\n" " " "\r" " "} $err]
  set resp "{\"error\":\"sharegy-openccu daemon not reachable on 127.0.0.1:8789 ($safe_err)\"}"
}

if {$tmpfile ne ""} {
  catch {file delete -force $tmpfile}
}

if {$status_code ne "200" && [string is integer -strict $status_code]} {
  puts "Status: $status_code"
}
puts "Content-Type: application/json; charset=utf-8"
puts "Cache-Control: no-store"
puts ""
puts -nonewline $resp
