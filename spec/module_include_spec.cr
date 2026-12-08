require "./spec_helper"

describe "LavinMQ classes" do
  # A repeated include puts the module's methods in front of the
  # superclass' overrides of them
  it "don't include a module their superclass already includes" do
    repeated = [] of String
    {% for t in Object.all_subclasses.select { |c| c.name.starts_with?("LavinMQ::") && c.superclass } %}
      {% inherited = [t.superclass] + t.superclass.ancestors %}
      {% for m in t.ancestors[0...(t.ancestors.size - inherited.size)].select { |a| inherited.includes?(a) } %}
        repeated << "{{ t }} includes {{ m }}"
      {% end %}
    {% end %}
    repeated.should be_empty
  end
end
