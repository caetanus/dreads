# frozen_string_literal: true

Gem::Specification.new do |s|
  s.name = "dreads-client"
  s.version = "0.1.0"
  s.summary = "The redis gem for dreads and for Redis alike: finds the shard of a key by itself, " \
              "and has a real server for unit tests"
  s.authors = ["dreads"]
  s.homepage = "https://github.com/caetanus/dreads"
  s.license = "MIT"
  s.required_ruby_version = ">= 3.0"
  s.files = Dir["lib/**/*.rb"] + ["README.md"]
  s.add_dependency "redis", ">= 5.0"
  s.add_dependency "redis-client", ">= 0.17"
end
