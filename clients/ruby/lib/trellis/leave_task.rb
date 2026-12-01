# frozen_string_literal: true

module Trellis
  # What `rails trellis:rollback` and `rails trellis:uninstall` run: for
  # the default instance (config.trellis.connect) and each of
  # config.trellis.instances, connect one with no background work, print
  # what the command will drop and empty, ask for confirmation, run it.
  #
  # Both destroy data, so confirmation is typed: the command's name at a
  # terminal, or CONFIRM=yes when there isn't one. Without either nothing
  # changes. Rails's protected-environment check (the one db:drop makes)
  # doesn't apply: production is where these run.
  module LeaveTask # :nodoc:
    # Raised when the operator didn't confirm; nothing changed.
    class NotConfirmed < StandardError; end

    COMMANDS = %i[rollback uninstall].freeze

    module_function

    # Runs `command` on every configured instance. `to` is rollback's TO=,
    # `confirm` the CONFIRM= value, `input`/`output` the terminal.
    def run(command, to: nil, confirm: nil, input: $stdin, output: $stdout)
      raise ArgumentError, "unknown command #{command.inspect}" unless COMMANDS.include?(command)
      if command == :uninstall && to
        raise ValidationError, "trellis:uninstall doesn't take TO="
      end

      instances = configured
      if instances.empty?
        raise ValidationError, "config.trellis.connect is not set: give it Trellis.connect's options"
      end

      instances.each do |what, options|
        leave(command, what, options, to:, confirm:, input:, output:)
      end
      nil
    end

    # [what, options] for each configured instance, the default first.
    def configured
      default = Railtie.connect_options
      named = Railtie.instance_options.map do |name, options|
        ["config.trellis.instances[#{name.inspect}]", options]
      end
      (default ? [["config.trellis.connect", default]] : []) + named
    end

    def leave(command, what, options, to:, confirm:, input:, output:)
      instance = Instance.connect(**options, staging: false, drain_threads: 0)
      begin
        plan = command == :rollback ? instance.rollback_plan(to:) : instance.uninstall_plan
        output.puts "#{what}:", plan[:description]
        confirm!(command, what, confirm, input, output)
        done = command == :rollback ? instance.rollback(to:) : instance.uninstall
        output.puts done_message(command, what, done)
      ensure
        instance.shutdown
      end
    end

    def confirm!(command, what, confirm, input, output)
      return if confirm == "yes"

      unless input.respond_to?(:tty?) && input.tty?
        raise NotConfirmed,
              "nothing changed for #{what}: set CONFIRM=yes to run trellis:#{command} without a terminal"
      end

      output.print "Type `#{command}` to go on: "
      output.flush
      return if input.gets&.strip == command.to_s

      raise NotConfirmed, "nothing changed for #{what}: not confirmed"
    end

    def done_message(command, what, plan)
      return "#{what}: uninstalled" if command == :uninstall

      "#{what}: rolled back: #{plan[:definitions].size} definitions queued. Now deploy the " \
        "earlier release and run its migrate (`rails trellis:migrate`); " \
        "it restores them and rebuilds every target."
    end
  end
end
