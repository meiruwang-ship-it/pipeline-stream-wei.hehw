#!/usr/bin/env ruby
# frozen_string_literal: true

require "date"
require "optparse"
require "yaml"

options = {
  manifest: "metadata/datasuite/hbase_hive_backup_chains.yaml",
  chain_id: "sg_llm_hbase_sync",
  mode: "monitor"
}

OptionParser.new do |opts|
  opts.banner = "Usage: ruby tools/datasuite/hbase_hive_backup_plan.rb [options]"
  opts.on("--manifest PATH", "Manifest path") { |v| options[:manifest] = v }
  opts.on("--chain-id ID", "Chain id, default sg_llm_hbase_sync") { |v| options[:chain_id] = v }
  opts.on("--run-date DATE", "Run date YYYY-MM-DD, default today") { |v| options[:run_date] = v }
  opts.on("--mode MODE", "monitor or execute-plan, default monitor") { |v| options[:mode] = v }
end.parse!

run_date = options[:run_date] ? Date.parse(options[:run_date]) : Date.today
grass_date = run_date - 1

manifest = YAML.load_file(options[:manifest])
chain = manifest.fetch("chains").find { |item| item["chain_id"] == options[:chain_id] }
abort("chain_id not found: #{options[:chain_id]}") unless chain

puts "# #{chain.fetch("display_name", chain["chain_id"])}"
puts
puts "- chain_id: #{chain["chain_id"]}"
puts "- region: #{chain["region"]}"
puts "- chain_type: #{chain["chain_type"]}"
puts "- mode: #{options[:mode]}"
puts "- run_date: #{run_date}"
puts "- grass_date: #{grass_date}"
puts

if options[:mode] != "monitor"
  puts "> Safety: this is still a plan only. Triggering Data Hub or Scheduler is a live platform action and needs explicit user approval."
  puts
end

chain.fetch("task_groups").each do |group|
  tasks = group.fetch("tasks", [])
  puts "## #{group["group_id"]} (#{tasks.length})"
  puts

  tasks.each_with_index do |task, index|
    puts "#{index + 1}. #{task["task_name"]}"
    puts "   role: #{task["task_role"]}" if task["task_role"]
    puts "   task_id: #{task["task_id"]}" if task["task_id"]
    puts "   task_url: #{task["task_url"]}" if task["task_url"]
    puts "   scheduler_path: #{task["scheduler_path"]}" if task["scheduler_path"]

    inputs = task["input_markers"] || []
    outputs = task["output_markers"] || []
    tables = task.dig("outputs", "hive_tables") || []

    puts "   input_markers: #{inputs.join(", ")}" unless inputs.empty?
    puts "   output_markers: #{outputs.join(", ")}" unless outputs.empty?
    puts "   output_tables: #{tables.join(", ")}" unless tables.empty?
  end
  puts
end

required_tables = chain.dig("chain_outputs", "required_tables") || []
unless required_tables.empty?
  puts "## Required Tables"
  puts
  required_tables.each { |table| puts "- #{table}" }
  puts
end

puts "## Codex Operating Rule"
puts
puts "1. Monitor/readiness checks can be generated from this plan without approval."
puts "2. Trigger, rerun, backfill, save, submit, or prod Scheduler actions require explicit approval in the current conversation."
puts "3. Keep hbase_sync, base_parse, and derived_outputs statuses separate in the report."
