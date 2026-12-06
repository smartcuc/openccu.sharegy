#!/bin/tclsh
# OpenCCU / RaspberryMatic Native Tcl Update-Check & Auto-Arch Download CGI for Sharegy WSS Client
# Hardened: only checks QUERY_STRING for cmd=download.

set repo "smartcuc/openccu.sharegy"
set local_ver "1.0.4"
catch {
  set fd [open "/usr/local/addons/sharegy/VERSION" r]
  set v [string trim [read $fd]]
  close $fd
  if {$v ne ""} { set local_ver $v }
}

set latest_ver $local_ver
set latest_tag "v$local_ver"
catch {
  set eff_url [string trim [exec curl -fsSLI -m 6 -o /dev/null -w "%{url_effective}" "https://github.com/$repo/releases/latest"]]
  set tag [lindex [split $eff_url "/"] end]
  set ver [string trimleft $tag "v"]
  if {[regexp {^[0-9]+\.[0-9]+} $ver]} {
    set latest_ver $ver
    set latest_tag $tag
  }
}

set qs ""
if {[info exists env(QUERY_STRING)]} { set qs $env(QUERY_STRING) }
set is_download [expr {[string first "&cmd=download&" "&${qs}&"] >= 0}]

if {$is_download} {
  set arch "amd64"
  catch {
    set m [string trim [exec uname -m]]
    if {$m eq "aarch64" || $m eq "arm64"} {
      set arch "arm64"
    } elseif {[string match "armv*" $m]} {
      set arch "armv7"
    }
  }
  set dl_url "https://github.com/$repo/releases/download/$latest_tag/sharegy-openccu-$latest_ver-$arch.tar.gz"
  puts "Status: 302 Found"
  puts "Location: $dl_url"
  puts "Content-Type: text/html; charset=utf-8"
  puts ""
  puts "<!doctype html><html><head><meta http-equiv=\"refresh\" content=\"0;url=$dl_url\"></head><body>Downloading <a href=\"$dl_url\">sharegy-openccu-$latest_ver-$arch.tar.gz</a>...</body></html>"
} else {
  puts "Content-Type: text/plain; charset=utf-8"
  puts "Cache-Control: no-store"
  puts ""
  puts $latest_ver
}
